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
	"math"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// The positive scenarios of node-drainer in Kubernetes mode (ADR-067). They drive node-drainer only as production
// does, through the harness of nodestore_scenario_test.go. The inputs are the Node, Pod and DrainRequest objects, and
// the NodeHealth objects that the writer of the platform connector and the NodeStores write.
//
// A scenario with pods creates its Node and pods before it starts node-drainer. The informers of node-drainer list
// the pods before node-drainer becomes ready, so the first decision of the node sees each pod. A pod that comes into
// the cache after that decision can let a drain end before node-drainer evicts the pod.

// Each fault that fault-quarantine holds gets a drain record, and node-drainer acts on its records (ADR-067, "The
// node-drainer and fault-remediation pass"). Each row has a node of its own.
func TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "a fault of the whole node drains the node and records Succeeded", run: drainWholeNode},
		{name: "a GPU fault evicts only the pods of its GPU and a second fault of the GPU joins", run: drainOneGPU},
		{name: "a fault that node-drainer cannot decide does not hold back the next fault", run: drainPastUndecided},
		{name: "a forced fault evicts a pod of a timeout namespace at once", run: drainForced},
		{name: "a forced GPU fault during a drain of the whole node forces only its GPU", run: drainForcedGPU},
		{name: "a GPU drain goes on after its fault cleared", run: func(t *testing.T) { drainAfterClear(t, false) }},
		{name: "a forced GPU drain keeps its force after its fault cleared",
			run: func(t *testing.T) { drainAfterClear(t, true) }},
		{name: "a dry-run drainer of a dry-run install records a dry-run drain", run: drainInDryRunInstall},
		{name: "a dry-run drainer records a dry-run drain and never ends a live record", run: drainInDryRun},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

// drainWholeNode drains the whole node for one fault. The record has no scope and starts in the pass that decides.
// After the pod is gone, the record is Succeeded with finishedAt, and the state label is drain-succeeded.
// fault-quarantine reads this record for its validation and its duration metrics. The label update at the end of the
// drain fails once. node-drainer moves the label before it records the end, so the next pass tries the move again.
//
// Then a connector write queues a pass with no new held fault. That pass writes nothing and evicts nothing, also when
// a pod started after the drain.
func drainWholeNode(t *testing.T) {
	node := scenarioNode(t, "whole-node", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	writes := &testutils.Faults{Path: scenarioStatusPath(node)}
	labels := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node)}
	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{writes, labels}})

	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]

	before := time.Now()
	s.quarantine(t, node)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
		Faults: []int64{seq}}), scenarioWait, scenarioPoll, "node-drainer starts a drain of the whole node")

	section := scenarioSection(t, s, node)
	require.Len(t, section.Drains, 1)
	assert.Equal(t, int64(1), section.Session, "the records belong to the session of fault-quarantine")
	assert.Equal(t, model.DrainMethodBuiltIn, section.Method, "the first record chooses the method of the session")

	started := section.Drains[0].StartedAt
	assert.WithinRange(t, started.Time, before.Add(-time.Second), time.Now(),
		"the drain starts on the clock of node-drainer in the pass that decides")

	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioApps, pod) },
		scenarioWait, scenarioPoll, "node-drainer evicts the pod")

	labels.Fail.Store(1) // the draining label is there, so the next label update is the one at the end of the drain
	scenarioDeletePod(t.Context(), t, scenarioApps, pod)

	require.Eventually(t, func() bool {
		label, _, err := scenarioStateLabel(s, node)

		return scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
			Faults: []int64{seq}})() && err == nil && label == string(statemanager.DrainSucceededLabelValue)
	}, scenarioWait, scenarioPoll, "the drain ends Succeeded and the node gets drain-succeeded")
	require.Zero(t, labels.Fail.Load(), "the label update at the end of the drain fails once")

	section = scenarioSection(t, s, node)
	require.Len(t, section.Drains, 1)

	done := section.Drains[0]
	require.NotNil(t, done.FinishedAt, "fault-quarantine reads finishedAt for its duration metrics")
	assert.False(t, done.FinishedAt.Before(&started), "the drain ends after it starts")
	assert.True(t, done.StartedAt.Equal(&started), "the end keeps the start of the drain")

	late := node + "-late"
	scenarioPodOn(t, node, scenarioApps, late, "")

	// node-drainer selects pods from its pod cache, so the pass after the trigger must find the late pod there.
	require.Eventually(t, func() bool {
		pods, err := s.passes.Load().cache.FindEvictablePodsInNamespaceAndNode(t.Context(), scenarioApps, node, nil)

		return err == nil && slices.ContainsFunc(pods, func(pod *corev1.Pod) bool { return pod.Name == late })
	}, scenarioWait, scenarioPoll, "the pod cache of node-drainer must have the late pod")

	written, labelled := writes.Count(http.MethodPatch), labels.Count(http.MethodPut)

	// fault-quarantine does not hold the fault of this write, so the pass that the write queues has no work. The
	// control node comes after that pass in the queue.
	scenarioTrigger(t, s, node)
	scenarioControl(t, s)
	scenarioNever(t, func() bool {
		return writes.Count(http.MethodPatch) != written || scenarioPodFootprint(s, scenarioApps, late) != "" ||
			labels.Count(http.MethodPut) != labelled
	}, "a pass with no work writes nothing and evicts no pod")
}

// drainOneGPU drains one GPU for a COMPONENT_RESET fault. Only the pod of that GPU is evicted. A second fault of the
// same GPU, which fault-quarantine joins to the session later, joins the record of the GPU.
func drainOneGPU(t *testing.T) {
	node := scenarioNode(t, "one-gpu", nil)
	drained, otherGPU, noGPU := node+"-gpu-0", node+"-gpu-1", node+"-cpu"
	scenarioPodOn(t, node, scenarioApps, drained, "GPU-0")
	scenarioPodOn(t, node, scenarioApps, otherGPU, "GPU-1")
	scenarioPodOn(t, node, scenarioApps, noGPU, "")

	s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")))
	first := scenarioSeqs(t, s, node)[0]
	s.quarantine(t, node)

	scope := scenarioGPU("GPU-0")
	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{Scope: scope, State: v1alpha1.RecordStateRunning,
		Faults: []int64{first}}), scenarioWait, scenarioPoll, "node-drainer starts a drain of GPU-0")

	started := scenarioSection(t, s, node).Drains[0].StartedAt

	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioApps, drained) },
		scenarioWait, scenarioPoll, "node-drainer evicts the pod of GPU-0")

	// fault-quarantine joins the second fault to the session with a write of its annotation only.
	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0"), scenarioCode("DCGM_FR_XID_ERROR")))
	second := scenarioSeqs(t, s, node)[1]
	scenarioAnnotate(t, s, node, false, scenarioEvents(scenarioView(t, s, node))...)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{Scope: scope, State: v1alpha1.RecordStateRunning,
		Faults: []int64{first, second}}), scenarioWait, scenarioPoll, "the second fault of GPU-0 joins its drain")
	assert.True(t, scenarioSection(t, s, node).Drains[0].StartedAt.Equal(&started),
		"a fault that joins keeps the start of the drain")

	scenarioDeletePod(t.Context(), t, scenarioApps, drained)
	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{Scope: scope,
		State: v1alpha1.RecordStateSucceeded, Faults: []int64{first, second}}),
		scenarioWait, scenarioPoll, "the drain of GPU-0 ends Succeeded")

	for _, pod := range []string{otherGPU, noGPU} {
		assert.Empty(t, scenarioPodFootprint(s, scenarioApps, pod), "pod %s does not use GPU-0", pod)
	}
}

// drainPastUndecided drains the node for a fault of the whole node that comes after a fault that node-drainer cannot
// decide. The COMPONENT_RESET fault names its GPU only by index, so its partial drain has no entity. It gets no
// record, and each pass counts evaluate_event_error.
func drainPastUndecided(t *testing.T) {
	node := scenarioNode(t, "past-undecided", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

	// Two writes put the fault that node-drainer cannot decide first in the order of the object.
	s.apply(t, scenarioFault(node, func(e *protos.HealthEvent) {
		e.EntitiesImpacted = []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}
		e.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	}))
	s.apply(t, scenarioFault(node))

	seqs := scenarioSeqs(t, s, node)
	require.Len(t, seqs, 2)

	s.quarantine(t, node)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
		Faults: []int64{seqs[1]}}), scenarioWait, scenarioPoll, "node-drainer drains the node for the second fault")
	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioApps, pod) },
		scenarioWait, scenarioPoll, "node-drainer evicts the pod")
	scenarioDeletePod(t.Context(), t, scenarioApps, pod)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
		Faults: []int64{seqs[1]}}), scenarioWait, scenarioPoll, "the drain ends Succeeded")

	section := scenarioSection(t, s, node)
	assert.NotContains(t, section.Skipped, seqs[0], "node-drainer does not skip a fault that it cannot decide")
	assert.NotContains(t, section.Stopped, seqs[0], "node-drainer does not stop a fault that it cannot decide")
	assert.Positive(t, getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", node),
		"each pass counts the fault that it cannot decide")
}

// drainForced drains the node for a fault with drainOverrides.force. node-drainer evicts the pod of a timeout namespace
// at once, and it does not wait for the timeout (ADR-067, "Changes in each component").
func drainForced(t *testing.T) {
	node := scenarioNode(t, "forced", nil)
	pod := node + "-batch"
	scenarioPodOn(t, node, scenarioTimeoutApps, pod, "")

	s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

	fault := scenarioFault(node)
	fault.DrainOverrides = &protos.BehaviourOverrides{Force: true}
	s.apply(t, fault)
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioTimeoutApps, pod) },
		scenarioWait, scenarioPoll, "node-drainer evicts the pod of a forced fault at once")
}

// drainForcedGPU drains GPU-0 for a forced fault of GPU-0 that comes while a drain of the whole node waits for the
// drain timeout. The forced fault gets a record of its own scope, so node-drainer evicts the pod of GPU-0 at once, and
// the pod of GPU-1 waits for the timeout, as in database mode.
func drainForcedGPU(t *testing.T) {
	node := scenarioNode(t, "forced-gpu", nil)
	gpu0, gpu1 := node+"-gpu-0", node+"-gpu-1"
	scenarioPodOn(t, node, scenarioTimeoutApps, gpu0, "GPU-0")
	scenarioPodOn(t, node, scenarioTimeoutApps, gpu1, "GPU-1")

	s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

	s.apply(t, scenarioFault(node))
	whole := scenarioSeqs(t, s, node)[0]
	s.quarantine(t, node)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
		Faults: []int64{whole}}), scenarioWait, scenarioPoll, "node-drainer starts a drain of the whole node")

	forced := scenarioFault(node, scenarioOnGPU("GPU-0"), scenarioCode("DCGM_FR_XID_ERROR"))
	forced.DrainOverrides = &protos.BehaviourOverrides{Force: true}
	s.apply(t, forced)
	seq := scenarioSeqs(t, s, node)[1]
	scenarioAnnotate(t, s, node, false, scenarioEvents(scenarioView(t, s, node))...)

	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioTimeoutApps, gpu0) },
		scenarioWait, scenarioPoll, "node-drainer evicts the pod of GPU-0 at once")
	scenarioNever(t, func() bool { return scenarioPodFootprint(s, scenarioTimeoutApps, gpu1) != "" },
		"the force of GPU-0 never evicts the pod of GPU-1 before the drain timeout")
	require.True(t, scenarioRecordsAre(s, node,
		scenarioRecord{State: v1alpha1.RecordStateRunning, Faults: []int64{whole}},
		scenarioRecord{Scope: scenarioGPU("GPU-0"), State: v1alpha1.RecordStateRunning, Faults: []int64{seq},
			Force: true})(),
		"the forced fault gets a forced drain of its GPU")
}

// drainAfterClear drains GPU-0 after its fault cleared, while a fault of GPU-1 holds the session. A built-in drain
// goes on until it ends or the session ends, as in database mode. The evictions fail until the fault cleared, so the
// eviction comes after the clear. The record ends with no faults, because the record keeps only open faults.
//
// With forced, the fault of GPU-0 sets drainOverrides.force, and its pod is in a timeout namespace. The record keeps
// the force after the clear, as database mode keeps the event of the drain. So node-drainer still evicts the pod at
// once, and does not wait for the drain timeout.
func drainAfterClear(t *testing.T, forced bool) {
	node := scenarioNode(t, "after-clear", nil)
	pod, namespace := node+"-gpu-0", scenarioApps
	fault := scenarioFault(node, scenarioOnGPU("GPU-0"))

	if forced {
		namespace = scenarioTimeoutApps
		fault.DrainOverrides = &protos.BehaviourOverrides{Force: true}
	}

	scenarioPodOn(t, node, namespace, pod, "GPU-0")

	evictions := &testutils.Faults{Method: http.MethodPost, Path: scenarioEvictionPath(namespace, pod)}
	evictions.Fail.Store(math.MaxInt32)
	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{evictions}})

	s.apply(t, fault, scenarioFault(node, scenarioOnGPU("GPU-1")))
	seqs := scenarioSeqs(t, s, node)
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return evictions.Count(http.MethodPost) > 0 }, scenarioWait, scenarioPoll,
		"node-drainer tries to evict the pod of GPU-0")
	scenarioClear(t, s, node, "GPU-0")

	// A pass that started before node-drainer saw the clear can still evict. So the test waits until the view of
	// node-drainer has the clear, and then for two more failed evictions: the pass of the second one read the view
	// with the clear. Each trigger queues a pass, so the backoff of the failed evictions does not slow the test.
	store := *s.store.Load()
	require.Eventually(t, func() bool {
		v, err := store.View(t.Context(), node)

		return err == nil && v != nil && !slices.ContainsFunc(v.Faults, func(f datastore.NodeFault) bool {
			return int64(f.Order) == seqs[0]
		})
	}, scenarioWait, scenarioPoll, "node-drainer sees the clear of GPU-0")

	for range 2 {
		tries := evictions.Count(http.MethodPost)
		scenarioTrigger(t, s, node)
		require.Eventually(t, func() bool { return evictions.Count(http.MethodPost) > tries }, scenarioWait,
			scenarioPoll, "node-drainer tries the eviction of GPU-0 again after it sees the clear")
	}

	evictions.Fail.Store(0)

	require.Eventually(t, func() bool { return scenarioEvicted(s, namespace, pod) }, scenarioWait, scenarioPoll,
		"the drain of GPU-0 evicts its pod after the fault cleared")
	scenarioDeletePod(t.Context(), t, namespace, pod)

	require.Eventually(t, scenarioRecordsAre(s, node,
		scenarioRecord{Scope: scenarioGPU("GPU-0"), State: v1alpha1.RecordStateSucceeded, Force: forced},
		scenarioRecord{Scope: scenarioGPU("GPU-1"), State: v1alpha1.RecordStateSucceeded, Faults: []int64{seqs[1]}}),
		scenarioWait, scenarioPoll, "the drain of GPU-0 ends Succeeded with no faults")
}

// drainInDryRunInstall runs node-drainer in dry run in a dry-run install. fault-quarantine records WouldQuarantine
// and does not cordon the node (ADR-067, "Dry run"). node-drainer records a dry-run drain, which ends with no pod left.
// The node carries the state label of an earlier live quarantine, as after a switch to dry run, and the end of the
// dry-run drain leaves it.
func drainInDryRunInstall(t *testing.T) {
	node := scenarioNode(t, "dry-run-install",
		map[string]string{statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue)})
	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), DryRun: true})

	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]
	v := scenarioRecordQuarantine(t, s, node, true)
	scenarioAnnotate(t, s, node, false, scenarioEvents(v)...)

	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
		Faults: []int64{seq}, DryRun: true}), scenarioWait, scenarioPoll,
		"node-drainer records a dry-run drain in a WouldQuarantine session")

	label, _, err := scenarioStateLabel(s, node)
	require.NoError(t, err)
	require.Equal(t, string(statemanager.QuarantinedLabelValue), label, "node-drainer in dry run sets no state label")
}

// drainInDryRun runs node-drainer in dry run while fault-quarantine is not in dry run. A live record of fault A exists,
// as when a rollout changes the mode of node-drainer alone, and no pod of GPU-A is left. node-drainer records a dry-run
// drain for fault B, and its dry-run eviction leaves the pod of GPU-B. It leaves the state label of fault-quarantine
// too, where a live drain sets draining. The live record counts as the decision of fault A, but node-drainer never
// acts on it, so it stays Running (ADR-067 safety rule "Dry run").
func drainInDryRun(t *testing.T) {
	node := scenarioNode(t, "dry-run", nil)
	pod := node + "-gpu-b"
	scenarioPodOn(t, node, scenarioApps, pod, "GPU-B")

	evictions := &testutils.Faults{Path: scenarioEvictionPath(scenarioApps, pod)}
	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), DryRun: true, Faults: []*testutils.Faults{evictions}})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-A")), scenarioFault(node, scenarioOnGPU("GPU-B")))

	seqs := scenarioSeqs(t, s, node)
	require.Len(t, seqs, 2)

	// The live record exists before the annotation, which queues the pass that decides.
	scenarioRecordQuarantine(t, s, node, false)
	s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
		Drains: []datastore.DrainRecord{{
			Scope: &datastore.Entity{EntityType: model.GPUUUIDEntityType, EntityValue: "GPU-A"},
			State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{datastore.OrderKey(seqs[0])},
			StartedAt: time.Now(),
		}}})
	scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)

	live := scenarioRecord{Scope: scenarioGPU("GPU-A"), State: v1alpha1.RecordStateRunning, Faults: []int64{seqs[0]}}
	dryRun := scenarioRecord{Scope: scenarioGPU("GPU-B"), State: v1alpha1.RecordStateRunning,
		Faults: []int64{seqs[1]}, DryRun: true}

	require.Eventually(t, scenarioRecordsAre(s, node, live, dryRun), scenarioWait, scenarioPoll,
		"fault B gets a dry-run record, and the live record decides fault A")
	require.Eventually(t, func() bool { return evictions.Count(http.MethodPost) > 0 }, scenarioWait, scenarioPoll,
		"node-drainer sends the dry-run eviction of the pod of GPU-B")

	polls := evictions.Count(http.MethodPost)

	scenarioNever(t, func() bool {
		label, _, err := scenarioStateLabel(s, node)

		return !scenarioRecordsAre(s, node, live, dryRun)() || scenarioPodFootprint(s, scenarioApps, pod) != "" ||
			err != nil || label != string(statemanager.QuarantinedLabelValue)
	}, "node-drainer in dry run never acts on the live record, never evicts and keeps the quarantined label")
	assert.Greater(t, evictions.Count(http.MethodPost), polls, "node-drainer polls the dry-run drain in the window")
}

// The drain timeout counts from the start of the drain record, on the clock of node-drainer (ADR-067, "The drain
// timeout"). A fault that the monitor reported long ago gets the whole timeout. A record that started more than the
// timeout ago lets node-drainer force-delete the pod.
func TestNodeStoreDrain_OldFault_GetsTheFullTimeout(t *testing.T) {
	tests := []struct {
		name string
		// reported is the age of the generatedTimestamp of the fault.
		reported time.Duration
		// started is the age of the start of a Running record that the test seeds before node-drainer decides. Zero
		// seeds no record, so node-drainer starts the record.
		started time.Duration
		// deleted is true when node-drainer must force-delete the pod.
		deleted bool
	}{
		{name: "a fault reported 2 hours ago waits the timeout from the start of its record", reported: 2 * time.Hour},
		{name: "a record that started 61 minutes ago force-deletes the pod", started: 61 * time.Minute, deleted: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "old-fault", nil)
			pod := node + "-batch"
			scenarioPodOn(t, node, scenarioTimeoutApps, pod, "")

			s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

			fault := scenarioFault(node)
			fault.GeneratedTimestamp = timestamppb.New(time.Now().Add(-tt.reported))
			s.apply(t, fault)
			seq := scenarioSeqs(t, s, node)[0]

			before := time.Now()

			if tt.started > 0 {
				// The record needs the method of its session. A record of a session with no method waits.
				scenarioRecordQuarantine(t, s, node, false)
				s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
					Drains: []datastore.DrainRecord{{
						State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{datastore.OrderKey(seq)},
						StartedAt: before.Add(-tt.started),
					}}})
				scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)
			} else {
				s.quarantine(t, node)
			}

			if tt.deleted {
				require.Eventually(t, func() bool { return scenarioPodGone(s, scenarioTimeoutApps, pod) },
					scenarioWait, scenarioPoll, "the timeout of the record is over, so node-drainer force-deletes the pod")
				require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
					Faults: []int64{seq}}), scenarioWait, scenarioPoll, "the drain ends Succeeded")

				section := scenarioSection(t, s, node)
				require.Len(t, section.Drains, 1)
				assert.WithinDuration(t, before.Add(-tt.started), section.Drains[0].StartedAt.Time, time.Second,
					"node-drainer keeps the start of the record")

				return
			}

			require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
				Faults: []int64{seq}}), scenarioWait, scenarioPoll, "node-drainer starts a drain")

			section := scenarioSection(t, s, node)
			require.Len(t, section.Drains, 1)
			assert.WithinRange(t, section.Drains[0].StartedAt.Time, before.Add(-time.Second), time.Now(),
				"the drain starts in the pass that decides, not when the monitor reported the fault")

			require.Eventually(t, func() bool { return getGaugeVecValue(t, metrics.NodeDrainTimeout, node) == 1 },
				scenarioWait, scenarioPoll, "node-drainer waits for the timeout of the pod")
			scenarioNever(t, func() bool { return scenarioPodFootprint(s, scenarioTimeoutApps, pod) != "" },
				"the pod gets the whole timeout from the start of the record")
		})
	}
}

// node-drainer checks, waits for and deletes a custom drain only by the name in its record (ADR-067, "The
// node-drainer and fault-remediation pass"). The Node owns each custom drain, so the custom drain goes with the Node.
// As with a database, one custom drain runs at a time on a node, in the order of the records. Each custom drain lists
// the pods of its scope. The write of the end of the first drain fails once. node-drainer deletes a custom drain only
// after that write, so it creates each custom drain once.
func TestNodeStoreDrain_CustomDrain_ByNameOwnedOneAtATime(t *testing.T) {
	node := scenarioNode(t, "custom", scenarioCustomLabels())
	pods := []string{node + "-gpu-0", node + "-gpu-1"}
	scenarioPodOn(t, node, scenarioApps, pods[0], "GPU-0")
	scenarioPodOn(t, node, scenarioApps, pods[1], "GPU-1")

	polls := &testutils.Faults{Path: scenarioDrainRequestsPath}
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	s := startDrainer(t, drainerOptions{Toml: scenarioCustomToml(), Faults: []*testutils.Faults{polls, writes}})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")))

	seqs, names := scenarioSeqs(t, s, node), scenarioRequestNames(t, s, node)
	require.Len(t, seqs, 2)

	first, second := names[0], names[1]
	s.quarantine(t, node)

	records := func(firstState, secondState v1alpha1.RecordState) func() bool {
		return scenarioRecordsAre(s, node,
			scenarioRecord{Scope: scenarioGPU("GPU-0"), State: firstState, Faults: []int64{seqs[0]}, Request: first},
			scenarioRecord{Scope: scenarioGPU("GPU-1"), State: secondState, Faults: []int64{seqs[1]}, Request: second})
	}
	require.Eventually(t, records(v1alpha1.RecordStateRunning, v1alpha1.RecordStateRunning), scenarioWait,
		scenarioPoll, "each GPU fault gets a custom drain record that names the custom drain of its fault")

	section := scenarioSection(t, s, node)
	assert.Equal(t, model.DrainMethodCustom, section.Method, "the first record chooses the method of the session")
	assert.Equal(t, model.CustomDrainNodeSelectorRuleSet, section.RuleSet)

	require.Eventually(t, func() bool { return scenarioRequestExists(first) }, scenarioWait, scenarioPoll,
		"the first record creates its custom drain")
	scenarioRequireOwnedDrainRequest(t, s, node, first, seqs[0], pods[0])

	gets := polls.Count(http.MethodGet)

	scenarioNever(t, func() bool { return !scenarioRequestGone(second) },
		"the second custom drain waits while the first one runs")
	assert.Greater(t, polls.Count(http.MethodGet), gets, "node-drainer reads the custom drains by name in the window")
	assert.Equal(t, []string{first}, scenarioDrainRequestNames(node), "one custom drain runs on the node")

	// node-drainer does not watch the DrainRequests, so after each completion a write queues the pass that reads it.
	writes.Fail.Store(1) // the first drain runs, so the next write of the section is the one of its end
	scenarioCompleteDrainRequest(t, first)
	scenarioTrigger(t, s, node)
	require.Eventually(t, func() bool {
		return records(v1alpha1.RecordStateSucceeded, v1alpha1.RecordStateRunning)() && scenarioRequestGone(first) &&
			scenarioRequestExists(second)
	}, scenarioWait, scenarioPoll, "the first drain ends Succeeded, its custom drain goes, and the second one starts")
	require.Zero(t, writes.Fail.Load(), "the write of the end of the first drain fails once")
	assert.NotNil(t, scenarioSection(t, s, node).Drains[0].FinishedAt)
	scenarioRequireOwnedDrainRequest(t, s, node, second, seqs[1], pods[1])

	label, _, err := scenarioStateLabel(s, node)
	require.NoError(t, err)
	assert.Equal(t, string(statemanager.DrainingLabelValue), label, "the second custom drain keeps the draining label")

	scenarioCompleteDrainRequest(t, second)
	scenarioTrigger(t, s, node)
	require.Eventually(t, func() bool {
		label, _, err := scenarioStateLabel(s, node)

		return records(v1alpha1.RecordStateSucceeded, v1alpha1.RecordStateSucceeded)() && scenarioRequestGone(second) &&
			err == nil && label == string(statemanager.DrainSucceededLabelValue)
	}, scenarioWait, scenarioPoll, "the second drain ends Succeeded, and the node gets drain-succeeded")
	assert.Equal(t, 2, polls.Count(http.MethodPost), "node-drainer creates the custom drain of each record once")
}

// One custom drain runs at a time on a node, as with a database (ADR-067, "Drain result"). A custom drain whose read
// failed can run, and so can a custom drain whose create lost its reply. So in both cases the next record waits.
func TestNodeStoreDrain_CustomDrainThatCanRun_NextCustomDrainWaits(t *testing.T) {
	tests := []struct {
		name   string
		method string // the method of the requests to the custom drains that fail
		// lost loses the reply of the first create. Otherwise node-drainer restarts after the first create, and the
		// first read of the restarted node-drainer fails. That is the read of the custom drain of the first record.
		lost bool
	}{
		{name: "one read of the running first custom drain fails", method: http.MethodGet},
		{name: "the first create lands and its reply is lost", method: http.MethodPost, lost: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "custom-can-run", scenarioCustomLabels())

			requests := &testutils.Faults{Method: tt.method, Path: scenarioDrainRequestsPath}
			if tt.lost {
				requests.Drop.Store(1)
			}

			opts := drainerOptions{Toml: scenarioCustomToml(), Faults: []*testutils.Faults{requests}}
			s := startDrainer(t, opts)

			s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")))
			names := scenarioRequestNames(t, s, node)
			s.quarantine(t, node)

			require.Eventually(t, func() bool { return scenarioRequestExists(names[0]) }, scenarioWait, scenarioPoll,
				"the first record creates its custom drain")

			if !tt.lost {
				s.stop()
				requests.Fail.Store(1)
				s.restart(t, opts)
			}

			reads := requests.Count(http.MethodGet)

			scenarioTrigger(t, s, node) // the waits of the node can make its backoff longer than the window
			scenarioNever(t, func() bool { return !scenarioRequestGone(names[1]) },
				"the second custom drain must wait while the first one can run")
			assert.Greater(t, requests.Count(http.MethodGet), reads, "node-drainer reads the custom drains in the window")
		})
	}
}

// A custom record whose fault cleared while it waited for its turn creates no custom drain (ADR-067, "How faults
// clear"). It does not hold the draining label, so the node gets drain-succeeded when the first custom drain ends.
func TestNodeStoreDrain_CustomRecordOfAClearedFault_CreatesNothing(t *testing.T) {
	node := scenarioNode(t, "custom-cleared", scenarioCustomLabels())
	polls := &testutils.Faults{Path: scenarioDrainRequestsPath}
	s := startDrainer(t, drainerOptions{Toml: scenarioCustomToml(), Faults: []*testutils.Faults{polls}})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")))
	seqs, names := scenarioSeqs(t, s, node), scenarioRequestNames(t, s, node)
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return scenarioRequestExists(names[0]) }, scenarioWait, scenarioPoll,
		"the first record creates its custom drain, and the second record waits")
	scenarioClear(t, s, node, "GPU-1")
	scenarioCompleteDrainRequest(t, names[0])

	require.Eventually(t, func() bool {
		label, _, err := scenarioStateLabel(s, node)

		return scenarioRecordsAre(s, node,
			scenarioRecord{Scope: scenarioGPU("GPU-0"), State: v1alpha1.RecordStateSucceeded, Faults: []int64{seqs[0]},
				Request: names[0]},
			scenarioRecord{Scope: scenarioGPU("GPU-1"), State: v1alpha1.RecordStateRunning, Request: names[1]})() &&
			err == nil && label == string(statemanager.DrainSucceededLabelValue)
	}, scenarioWait, scenarioPoll, "the first drain ends, and the node gets drain-succeeded")

	reads := polls.Count(http.MethodGet)

	scenarioTrigger(t, s, node)
	scenarioNever(t, func() bool { return !scenarioRequestGone(names[1]) },
		"node-drainer must not create a custom drain for a record whose fault cleared")
	assert.Greater(t, polls.Count(http.MethodGet), reads, "node-drainer reads the custom drain of the second record")
}

// A record whose fault cleared lets the next record start its custom drain. Then the GPU of the first record fails
// again, and the new fault joins that record. node-drainer reads each custom drain of the node before a record creates
// one. So the record waits while the other custom drain runs (ADR-067, "Drain result").
func TestNodeStoreDrain_CustomRecordThatResumes_WaitsForTheRunningCustomDrain(t *testing.T) {
	node := scenarioNode(t, "custom-resumes", scenarioCustomLabels())
	polls := &testutils.Faults{Path: scenarioDrainRequestsPath}
	s := startDrainer(t, drainerOptions{Toml: scenarioCustomToml(), Faults: []*testutils.Faults{polls}})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")),
		scenarioFault(node, scenarioOnGPU("GPU-2")))
	names := scenarioRequestNames(t, s, node)
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return scenarioRequestExists(names[0]) }, scenarioWait, scenarioPoll,
		"the first record creates its custom drain")
	scenarioClear(t, s, node, "GPU-1")
	scenarioCompleteDrainRequest(t, names[0])
	require.Eventually(t, func() bool { return scenarioRequestExists(names[2]) }, scenarioWait, scenarioPoll,
		"the record of GPU-1 creates nothing, so the record of GPU-2 starts its custom drain")

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-1")))
	v := scenarioView(t, s, node)
	again := scenarioSeqOn(t, v, "GPU-1")
	scenarioAnnotate(t, s, node, false, scenarioEvents(v)...)
	require.Eventually(t, func() bool {
		record := scenarioRecordOf(s.section(node), again)

		return record != nil && record.Request == names[1]
	}, scenarioWait, scenarioPoll, "the new fault of GPU-1 joins the record of GPU-1")

	reads := polls.Count(http.MethodGet)

	scenarioTrigger(t, s, node) // the waits of the node can make its backoff longer than the window
	scenarioNever(t, func() bool { return !scenarioRequestGone(names[1]) },
		"the record of GPU-1 must wait while the custom drain of GPU-2 runs")
	assert.Greater(t, polls.Count(http.MethodGet), reads, "node-drainer reads the custom drains in the window")
}

// An operator turns custom drain off during a session that recorded the custom drain. A Running custom record then
// waits and never turns Succeeded, so fault-remediation never acts on a drain that did not run. A new fault that
// starts a record waits for a method that can run (ADR-067, "Drain decision"). A new fault that joins a record gets no
// method check, as database mode marks a covered event AlreadyDrained before it selects a method.
func TestNodeStoreDrain_CustomDrainTurnedOff_NewFaultJoinsOrWaits(t *testing.T) {
	tests := []struct {
		name  string
		state datastore.RecordState // the state of the custom record of GPU-0
		gpu   string                // the GPU of the new fault
		joins bool                  // the new fault joins the record of GPU-0
	}{
		{name: "a Running record and a fault of another GPU", state: datastore.RecordStateRunning, gpu: "GPU-1"},
		{name: "a Succeeded record and a new fault of its GPU", state: datastore.RecordStateSucceeded, gpu: "GPU-0",
			joins: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "custom-off", nil)
			pods := []string{node + "-gpu-0", node + "-gpu-1"}
			scenarioPodOn(t, node, scenarioApps, pods[0], "GPU-0")
			scenarioPodOn(t, node, scenarioApps, pods[1], "GPU-1")

			// node-drainer runs with custom drain off. It decides nothing before the annotation holds the faults.
			s := startDrainer(t, drainerOptions{Toml: scenarioToml()})

			s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")))
			v := scenarioRecordQuarantine(t, s, node, false)
			seeded := scenarioSeqOn(t, v, "GPU-0")
			record := scenarioRecord{Scope: scenarioGPU("GPU-0"), State: v1alpha1.RecordState(tt.state),
				Faults: []int64{seeded}, Request: scenarioRequestName(node, types.UID(v.ID), seeded)}
			s.seedDrain(t, node, datastore.DrainStatus{Session: v.Quarantine.Session, Method: model.DrainMethodCustom,
				Drains: []datastore.DrainRecord{{
					Scope: &datastore.Entity{EntityType: model.GPUUUIDEntityType, EntityValue: "GPU-0"},
					State: tt.state, Faults: []datastore.OrderKey{datastore.OrderKey(seeded)}, StartedAt: time.Now(),
					Request: record.Request,
				}}})

			s.apply(t, scenarioFault(node, scenarioOnGPU(tt.gpu), scenarioCode("DCGM_FR_XID_ERROR")))
			v = scenarioView(t, s, node)
			scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)

			if tt.joins {
				record.Faults = append(record.Faults, int64(v.Latest))
				require.Eventually(t, scenarioRecordsAre(s, node, record), scenarioWait, scenarioPoll,
					"the new fault joins the Succeeded record of its GPU")

				return
			}

			waits := func() float64 {
				return getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordedCustomDrainUnavailable,
					node)
			}
			require.Eventually(t, func() bool { return waits() > 0 }, scenarioWait, scenarioPoll,
				"node-drainer finds that custom drain is off")

			before := waits()

			scenarioNever(t, func() bool {
				section := s.section(node)

				return section == nil || !scenarioRecordsAre(s, node, record)() || len(section.Skipped) > 0 ||
					len(section.Stopped) > 0 || scenarioPodFootprint(s, scenarioApps, pods[0]) != "" ||
					scenarioPodFootprint(s, scenarioApps, pods[1]) != ""
			}, "the custom record must wait, and the new fault must get no decision and no drain")
			assert.Greater(t, waits(), before, "the passes run in the window")
		})
	}
}

// The decision write of node-drainer loses to a write of fault-remediation to its own section. A write of
// node-drainer is conditional on its view, so it fails with ErrViewChanged (ADR-067, "Rules for every write").
// node-drainer does not watch the section of fault-remediation, so only its requeue after ErrViewChanged brings the
// node back. The next pass records the drain and evicts the pod.
func TestNodeStoreDrain_WriteLosesToAnotherSection_RecordsAfterTheRequeue(t *testing.T) {
	node := scenarioNode(t, "loses-race", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	// The hook runs once, before the first write of node-drainer. It writes the section of fault-remediation with a raw
	// status patch, as fault-remediation does. It runs in a request of node-drainer, so it reports an error with
	// t.Errorf.
	var ran atomic.Bool

	sections := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node), Before: func() {
		object := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}
		patch := client.RawPatch(types.MergePatchType,
			[]byte(`{"status":{"faultRemediation":{"session":1,"reportAgainUpTo":0}}}`))

		if err := scenarioNH.Status().Patch(t.Context(), object, patch); err != nil {
			t.Errorf("write the section of fault-remediation: %v", err)
		}

		ran.Store(true)
	}}
	// The backoff is 2 minutes, so only the requeue of the lost race can run the pass that records.
	opts := drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{sections}, RequeueBase: 2 * time.Minute}
	s := startDrainer(t, opts)

	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]

	// node-drainer is stopped while the test writes the session and the annotation. After the restart, the first list
	// queues the node once, and no notification of the session or the annotation comes. So that pass is the one pass
	// that decides, and only the requeue of the lost race can bring the node back.
	s.stop()
	scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)
	scenarioRecordQuarantine(t, s, node, false)
	s.restart(t, opts)

	require.Eventually(t, func() bool {
		return scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
			Faults: []int64{seq}})() && scenarioEvicted(s, scenarioApps, pod)
	}, scenarioWait, scenarioPoll, "node-drainer records the drain after the requeue and evicts the pod")

	require.True(t, ran.Load(), "fault-remediation writes its section before the first write of node-drainer")

	// The time from the reply of the lost write to the start of the next write is the delay of the retry.
	calls := sections.Calls()
	require.Len(t, calls, 2, "the first write loses, and the write of the requeue lands")
	assert.GreaterOrEqual(t, calls[1].Start.Sub(calls[0].End), 800*time.Millisecond,
		"the second write comes from the requeue of 1 second, not from another pass")
	assert.Zero(t, getCounterVecValue(t, metrics.ProcessingErrors, "update_status_error", node),
		"a lost race counts no error")

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)
	require.NotNil(t, object)
	assert.NotNil(t, object.Status.FaultRemediation, "node-drainer writes only its own section")
}

// A drain in the default mode of the chart, AllowCompletion, waits for a pod. Then the Node goes. The next poll finds
// no Node of the object, so it removes node_drainer_awaiting_completion_event_timestamp_seconds of the node, as
// database mode does. So an alert on the age of the wait does not fire for a Node that no longer exists. envtest runs
// no garbage collector, so the NodeHealth object and the pod stay.
func TestNodeStoreDrain_NodeDeletedWhileTheDrainWaits_RemovesTheWaitGauge(t *testing.T) {
	node := scenarioNode(t, "node-deleted", nil)
	scenarioPodOn(t, node, scenarioApps, node+"-job", "")

	toml := scenarioToml()
	toml.UserNamespaces = []config.UserNamespace{{Name: "*", Mode: config.ModeAllowCompletion}}
	s := startDrainer(t, drainerOptions{Toml: toml})

	s.apply(t, scenarioFault(node))
	s.quarantine(t, node)

	waits := func() bool { return gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, node) }
	require.Eventually(t, waits, scenarioWait, scenarioPoll, "node-drainer reports that the drain waits for the pod")

	require.NoError(t, s.kube.CoreV1().Nodes().Delete(t.Context(), node, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return !waits() }, scenarioWait, scenarioPoll,
		"node-drainer removes the wait of a Node that is gone")
}

// Two scoped drains wait for their pods, so the wait gauge shows the earlier start. When the earlier drain ends, the
// gauge shows the start of the drain that still waits, as in database mode. So an alert does not report the age of a
// wait that ended.
func TestNodeStoreDrain_EarlierWaitEnds_WaitGaugeShowsTheNextWait(t *testing.T) {
	node := scenarioNode(t, "wait-ends", nil)
	gpu0, gpu1 := node+"-gpu-0", node+"-gpu-1"
	scenarioPodOn(t, node, scenarioApps, gpu0, "GPU-0")
	scenarioPodOn(t, node, scenarioApps, gpu1, "GPU-1")

	toml := scenarioToml()
	toml.UserNamespaces = []config.UserNamespace{{Name: "*", Mode: config.ModeAllowCompletion}}
	s := startDrainer(t, drainerOptions{Toml: toml})

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")))
	seqs := scenarioSeqs(t, s, node)
	scenarioRecordQuarantine(t, s, node, false)

	earlier := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	later := time.Now().Add(-time.Hour).Truncate(time.Second)

	running := func(gpu string, seq int64, start time.Time) datastore.DrainRecord {
		return datastore.DrainRecord{
			Scope: &datastore.Entity{EntityType: model.GPUUUIDEntityType, EntityValue: gpu},
			State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{datastore.OrderKey(seq)}, StartedAt: start,
		}
	}
	s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
		Drains: []datastore.DrainRecord{running("GPU-0", seqs[0], earlier), running("GPU-1", seqs[1], later)}})
	scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)

	shows := func(at time.Time) func() bool {
		return func() bool {
			return gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, node) &&
				getGaugeVecValue(t, metrics.NodeDrainAwaitingCompletionEventTimestamp, node) == float64(at.Unix())
		}
	}
	require.Eventually(t, shows(earlier), scenarioWait, scenarioPoll, "the gauge shows the earlier wait")

	scenarioDeletePod(t.Context(), t, scenarioApps, gpu0)
	scenarioTriggerUntil(t, s, node, func(ctx context.Context) bool { // the waits of the node can make its backoff long
		record := scenarioRecordOf(scenarioSectionOf(ctx, s.nh, node), seqs[0])

		return record != nil && record.State == v1alpha1.RecordStateSucceeded && shows(later)()
	}, "the gauge shows the wait of GPU-1 after the drain of GPU-0 ended")
}

// scenarioPodGone reports whether the pod namespace/name no longer exists, as after a delete with no grace period.
func scenarioPodGone(s *drainerScenario, namespace, name string) bool {
	_, err := s.kube.CoreV1().Pods(namespace).Get(context.Background(), name, metav1.GetOptions{})

	return apierrors.IsNotFound(err)
}

// scenarioRequestName returns the name of the custom drain that a record starts for the fault with seq of the object
// with uid. The name is GenerateCRName with the event ID of the fault (ADR-067).
func scenarioRequestName(node string, uid types.UID, seq int64) string {
	return customdrain.GenerateCRName(node, string(uid)+"-"+strconv.FormatInt(seq, 10))
}

// scenarioRequestNames returns the name of the custom drain that a record starts for each open fault of node, in the
// order of the object.
func scenarioRequestNames(t *testing.T, s *drainerScenario, node string) []string {
	t.Helper()

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	var names []string
	for _, seq := range scenarioSeqs(t, s, node) {
		names = append(names, scenarioRequestName(node, object.UID, seq))
	}

	return names
}

// scenarioRequestExists reports whether the DrainRequest name exists. A failed read counts as no DrainRequest, so a
// condition of require.Eventually cannot pass on a read error.
func scenarioRequestExists(name string) bool {
	found, err := scenarioDrainRequestExists(name)

	return err == nil && found
}

// scenarioRequestGone reports whether the DrainRequest name is gone. A failed read counts as a DrainRequest, so a
// require.Never check that the DrainRequest is not gone cannot pass on read errors.
func scenarioRequestGone(name string) bool {
	found, err := scenarioDrainRequestExists(name)

	return err == nil && !found
}

// scenarioGPU returns the scope of a drain record of the GPU with the UUID uuid.
func scenarioGPU(uuid string) *v1alpha1.Entity {
	return &v1alpha1.Entity{Type: model.GPUUUIDEntityType, Value: uuid}
}

// scenarioClear clears the fault of the GPU gpu of node with a healthy event, as the platform connector writes it.
// Then fault-quarantine writes its annotation with the open faults that are left.
func scenarioClear(t *testing.T, s *drainerScenario, node, gpu string) {
	t.Helper()

	healthy := scenarioFault(node, scenarioOnGPU(gpu))
	healthy.IsHealthy, healthy.IsFatal = true, false
	s.apply(t, healthy)
	scenarioAnnotate(t, s, node, false, scenarioEvents(scenarioView(t, s, node))...)
}

// scenarioRequireOwnedDrainRequest checks the DrainRequest name of node: the Node owns it, so the garbage collector
// deletes it with the Node. The template got the event ID of the fault with seq, and pod as the one pod to drain.
func scenarioRequireOwnedDrainRequest(t *testing.T, s *drainerScenario, node, name string, seq int64, pod string) {
	t.Helper()

	n, err := s.kube.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
	require.NoError(t, err)

	request, err := scenarioDrainRequest(name)
	require.NoError(t, err)
	require.NotNil(t, request, "the DrainRequest %s must exist", name)

	owners := request.GetOwnerReferences()
	require.Len(t, owners, 1, "the Node is the one owner of the DrainRequest %s", name)
	assert.Equal(t, "v1", owners[0].APIVersion)
	assert.Equal(t, "Node", owners[0].Kind)
	assert.Equal(t, node, owners[0].Name)
	assert.Equal(t, n.UID, owners[0].UID, "the owner is this Node, not an earlier Node with the same name")

	eventID, _, err := unstructured.NestedString(request.Object, "spec", "healthEventID")
	require.NoError(t, err)

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)
	require.NotNil(t, object)
	assert.Equal(t, string(object.UID)+"-"+strconv.FormatInt(seq, 10), eventID,
		"the template gets the event ID in the name of the custom drain")

	drained, _, err := unstructured.NestedMap(request.Object, "spec", "podsToDrain")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{scenarioApps: []any{pod}}, drained,
		"the custom drain lists the pods of the scope of its record")
}
