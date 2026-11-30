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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// These tests cover a maintenance CR name that another target holds. The CR name comes from the node and the
// event ID only. An earlier version could pick GPU B of an event with GPUs A and B, and the current selector picks
// A, the first GPU in event order.

const (
	replayGPUA = "GPU-aaaaaaaa-0000-0000-0000-000000000001"
	replayGPUB = "GPU-bbbbbbbb-0000-0000-0000-000000000002"
)

var gpuResetGVR = schema.GroupVersionResource{Group: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Resource: "gpuresets"}

// gpuResetReplay is a drained node, quarantined for an event with GPUs A and B and for any other events.
type gpuResetReplay struct {
	nodeName string
	eventID  string
	crName   string
	r        *FaultRemediationReconciler
	watcher  *MockChangeStreamWatcher

	mu           sync.Mutex
	statusWrites map[string][]datastore.HealthEventStatus
}

func gpuResetEvent(id, nodeName string, uuids ...string) *protos.HealthEvent {
	event := &protos.HealthEvent{Id: id, NodeName: nodeName, RecommendedAction: protos.RecommendedAction_COMPONENT_RESET}
	for _, uuid := range uuids {
		event.EntitiesImpacted = append(event.EntitiesImpacted, &protos.Entity{EntityType: "GPU_UUID", EntityValue: uuid})
	}

	return event
}

func newGPUResetReplay(ctx context.Context, t *testing.T, prefix string, maxAttempts int,
	otherEvents ...*protos.HealthEvent) *gpuResetReplay {
	t.Helper()

	nodeName := testutils.GenerateTestNodeName(prefix)
	eventID := prefix + "-event"
	replay := &gpuResetReplay{
		nodeName:     nodeName,
		eventID:      eventID,
		crName:       "maintenance-" + nodeName + "-" + eventID,
		statusWrites: map[string][]datastore.HealthEventStatus{},
	}

	healthEvents := []*protos.HealthEvent{gpuResetEvent(eventID, nodeName, replayGPUA, replayGPUB)}
	for _, other := range otherEvents {
		other.NodeName = nodeName
		healthEvents = append(healthEvents, other)
	}

	createTestNode(ctx, nodeName, quarantineAnnotationForTest(t, healthEvents...), map[string]string{"test": "label"})
	t.Cleanup(func() {
		for _, event := range healthEvents {
			_ = testDynamic.Resource(gpuResetGVR).Delete(context.Background(),
				"maintenance-"+nodeName+"-"+event.Id, metav1.DeleteOptions{})
		}

		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	stateManager := statemanager.NewStateManager(testClient)
	for _, label := range []statemanager.NVSentinelStateLabelValue{
		statemanager.QuarantinedLabelValue, statemanager.DrainingLabelValue,
	} {
		_, err := stateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName, label, false)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		cached := &corev1.Node{}
		err := ctrlRuntimeClient.Get(ctx, client.ObjectKey{Name: nodeName}, cached)

		return err == nil &&
			cached.Labels[statemanager.NVSentinelStateLabelKey] == string(statemanager.DrainingLabelValue)
	}, 5*time.Second, 50*time.Millisecond, "the cache should show the state label")

	store := &MockHealthEventStore{}
	store.UpdateHealthEventStatusFn = func(_ context.Context, id string, status datastore.HealthEventStatus) error {
		replay.mu.Lock()
		defer replay.mu.Unlock()

		replay.statusWrites[id] = append(replay.statusWrites[id], status)

		return nil
	}

	for _, event := range healthEvents {
		entities := []any{}
		for _, entity := range event.EntitiesImpacted {
			entities = append(entities, map[string]any{"entitytype": entity.EntityType, "entityvalue": entity.EntityValue})
		}

		store.SeedEvent(t, datastore.Event{
			"_id": event.Id,
			"healtheventstatus": map[string]any{
				"nodequarantined":        string(model.Quarantined),
				"userpodsevictionstatus": map[string]any{"status": string(model.AlreadyDrained)},
			},
			"healthevent": map[string]any{
				"id":                event.Id,
				"nodename":          nodeName,
				"checkname":         event.CheckName,
				"recommendedaction": int32(protos.RecommendedAction_COMPONENT_RESET),
				"entitiesimpacted":  entities,
			},
		})
	}

	remediationClient, err := remediation.NewRemediationClient(ctrlRuntimeClient, false, config.TomlConfig{
		Template:               config.Template{MountPath: "./templates"},
		RemediationActions:     restartAndResetRemediationActions,
		MaxRemediationAttempts: maxAttempts,
	})
	require.NoError(t, err)

	replay.watcher = NewMockChangeStreamWatcher()
	replay.r = NewFaultRemediationReconciler(nil, replay.watcher, store, ReconcilerConfig{
		RemediationClient: remediationClient,
		StateManager:      stateManager,
		NodeReader:        ctrlRuntimeAPIReader,
		UpdateMaxRetries:  3,
		UpdateRetryDelay:  100 * time.Millisecond,
	}, false)

	return replay
}

// createLegacyCR creates the CR that an earlier version created for the event: a GPUReset for uuid, without the
// equivalence group marker.
func (g *gpuResetReplay) createLegacyCR(ctx context.Context, t *testing.T, uuid string) *unstructured.Unstructured {
	t.Helper()

	legacy := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "janitor.dgxc.nvidia.com/v1alpha1",
		"kind":       "GPUReset",
		"metadata":   map[string]any{"name": g.crName},
		"spec": map[string]any{
			"nodeName": g.nodeName,
			"selector": map[string]any{"uuids": []any{uuid}},
		},
	}}

	created, err := testDynamic.Resource(gpuResetGVR).Create(ctx, legacy, metav1.CreateOptions{})
	require.NoError(t, err)

	return created
}

func (g *gpuResetReplay) deleteCR(ctx context.Context, t *testing.T, name string) {
	t.Helper()

	require.NoError(t, testDynamic.Resource(gpuResetGVR).Delete(ctx, name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		_, err := testDynamic.Resource(gpuResetGVR).Get(ctx, name, metav1.GetOptions{})

		return apierrors.IsNotFound(err)
	}, 5*time.Second, 50*time.Millisecond)
}

func (g *gpuResetReplay) reconcile(ctx context.Context, eventID string) (ctrl.Result, error) {
	return g.r.Reconcile(ctx, reconcileRequest{documentID: eventID, resumeToken: eventID + "-token"})
}

// state reads the remediation state from the API server, not from the reconciler's cache.
func (g *gpuResetReplay) state(ctx context.Context, t *testing.T) *annotation.RemediationStateAnnotation {
	t.Helper()

	node, err := testClient.CoreV1().Nodes().Get(ctx, g.nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	state := &annotation.RemediationStateAnnotation{EquivalenceGroups: map[string]annotation.EquivalenceGroupState{}}
	if value, ok := node.Annotations[annotation.AnnotationKey]; ok {
		require.NoError(t, json.Unmarshal([]byte(value), state))
	}

	return state
}

func (g *gpuResetReplay) faultRemediatedWrites(eventID string) []*bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	var writes []*bool

	for _, status := range g.statusWrites[eventID] {
		if status.FaultRemediated != nil {
			writes = append(writes, status.FaultRemediated)
		}
	}

	return writes
}

func getGPUReset(ctx context.Context, t *testing.T, name string) (*unstructured.Unstructured, []string) {
	t.Helper()

	cr, err := testDynamic.Resource(gpuResetGVR).Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)

	uuids, _, err := unstructured.NestedStringSlice(cr.Object, "spec", "selector", "uuids")
	require.NoError(t, err)

	return cr, uuids
}

// On replay the selector picks A, and the legacy CR for B holds the name. The CR for B and its group association must
// stay intact, and the event must stay unresolved: no FaultRemediated status, no label change, no checkpoint. Once
// the legacy CR is deleted, the event goes on to remediate A.
func TestReconcile_ReplayWithLegacyCRForAnotherGPU_LeavesEventUnresolved(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 30*time.Second)
	defer cancel()

	g := newGPUResetReplay(ctx, t, "legacy-gpureset", 0)
	legacy := g.createLegacyCR(ctx, t, replayGPUB)
	require.NoError(t, g.r.annotationManager.UpdateRemediationState(ctx, g.nodeName, "reset-"+replayGPUB, g.crName,
		protos.RecommendedAction_COMPONENT_RESET.String()))

	mismatchesBefore := getCounterVecValue(t, metrics.ProcessingErrors, "cr_target_mismatch", g.nodeName)

	_, err := g.reconcile(ctx, g.eventID)
	assert.ErrorIs(t, err, remediation.ErrMaintenanceCRTargetMismatch, "the event must be retried")

	kept, uuids := getGPUReset(ctx, t, g.crName)
	assert.Equal(t, legacy.GetUID(), kept.GetUID(), "the legacy CR must not be replaced")
	assert.Equal(t, []string{replayGPUB}, uuids, "the legacy CR for B must stay intact")

	state := g.state(ctx, t)
	assert.Equal(t, g.crName, state.EquivalenceGroups["reset-"+replayGPUB].MaintenanceCR, "B keeps its association")
	assert.NotContains(t, state.EquivalenceGroups, "reset-"+replayGPUA, "A must not be associated with B's CR")

	assert.Empty(t, g.faultRemediatedWrites(g.eventID), "the event must stay unresolved")
	assert.Equal(t, string(statemanager.DrainingLabelValue), nodeStateLabel(ctx, t, g.nodeName),
		"the state label stays unchanged while the event waits")
	assert.Empty(t, g.watcher.MarkProcessedTokens(), "the event must not be checkpointed")
	assert.Equal(t, mismatchesBefore+1, getCounterVecValue(t, metrics.ProcessingErrors, "cr_target_mismatch", g.nodeName))

	g.deleteCR(ctx, t, g.crName)

	_, err = g.reconcile(ctx, g.eventID)
	require.NoError(t, err)

	created, uuids := getGPUReset(ctx, t, g.crName)
	assert.NotEqual(t, legacy.GetUID(), created.GetUID())
	assert.Equal(t, []string{replayGPUA}, uuids, "the event must go on to remediate A")
	assert.Equal(t, "reset-"+replayGPUA, created.GetAnnotations()[crstatus.EquivalenceGroupAnnotationKey])
	assert.Equal(t, g.crName, g.state(ctx, t).EquivalenceGroups["reset-"+replayGPUA].MaintenanceCR)
	assert.Equal(t, []*bool{new(true)}, g.faultRemediatedWrites(g.eventID))
	assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, g.nodeName))
}

// The node annotation records B's legacy CR under B's group. After that CR is deleted, the replay creates a CR for
// A with the same name. A later event for B must get no coverage from A's CR, in the existing CR decision or in
// the partial recovery check, and must get its own CR.
func TestReconcile_CRNameTakenByAnotherGroup_GivesNoCoverageToStaleGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 30*time.Second)
	defer cancel()

	// Another check keeps B's event apart from the replayed event in the quarantine annotation.
	eventForB := gpuResetEvent("stale-group-event-b", "", replayGPUB)
	eventForB.CheckName = "GpuMemWatch"
	g := newGPUResetReplay(ctx, t, "stale-group", 0, eventForB)
	g.createLegacyCR(ctx, t, replayGPUB)
	require.NoError(t, g.r.annotationManager.UpdateRemediationState(ctx, g.nodeName, "reset-"+replayGPUB, g.crName,
		protos.RecommendedAction_COMPONENT_RESET.String()))
	g.deleteCR(ctx, t, g.crName)

	_, err := g.reconcile(ctx, g.eventID)
	require.NoError(t, err)

	_, uuids := getGPUReset(ctx, t, g.crName)
	require.Equal(t, []string{replayGPUA}, uuids, "the replay recreates the name for A")

	state := g.state(ctx, t)
	require.Equal(t, g.crName, state.EquivalenceGroups["reset-"+replayGPUB].MaintenanceCR,
		"B's stale reference stays readable")

	groupConfigB, err := common.GetGroupConfigForEvent(restartAndResetRemediationActions, eventForB)
	require.NoError(t, err)

	covered, err := g.r.coveredByActiveRemediationCR(ctx, groupConfigB, state)
	require.NoError(t, err)
	assert.False(t, covered, "partial recovery must not count A's CR for B")

	result, err := g.reconcile(ctx, eventForB.Id)
	require.NoError(t, err)
	assert.Zero(t, result.RequeueAfter, "B must not wait on A's CR")

	crNameB := "maintenance-" + g.nodeName + "-" + eventForB.Id
	_, uuids = getGPUReset(ctx, t, crNameB)
	assert.Equal(t, []string{replayGPUB}, uuids, "B gets its own CR")
	assert.Equal(t, crNameB, g.state(ctx, t).EquivalenceGroups["reset-"+replayGPUB].MaintenanceCR)

	_, uuids = getGPUReset(ctx, t, g.crName)
	assert.Equal(t, []string{replayGPUA}, uuids, "A's CR stays intact")
}

// failingRelease is an annotation manager whose ReleaseRemediationAttempt fails, like a lost Node update.
type failingRelease struct {
	annotation.NodeAnnotationManagerInterface
}

func (failingRelease) ReleaseRemediationAttempt(context.Context, string, string) error {
	return errors.New("node update failed")
}

// With one attempt allowed, a name collision must not spend it. The collision is found before an attempt is counted,
// so even a failed release cannot leave the budget spent. After the legacy CR is deleted, the next pass creates A's
// CR instead of giving up with remediation-failed.
func TestReconcile_CRNameCollision_DoesNotUseAttemptBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 30*time.Second)
	defer cancel()

	g := newGPUResetReplay(ctx, t, "collision-budget", 1)
	g.r.annotationManager = failingRelease{NodeAnnotationManagerInterface: g.r.annotationManager}
	g.createLegacyCR(ctx, t, replayGPUB)

	for range 2 {
		_, err := g.reconcile(ctx, g.eventID)
		require.ErrorIs(t, err, remediation.ErrMaintenanceCRTargetMismatch)
		assert.NotContains(t, g.state(ctx, t).EquivalenceGroups, "reset-"+replayGPUA, "the wait must not use an attempt")
		assert.NotEqual(t, string(statemanager.RemediationFailedLabelValue), nodeStateLabel(ctx, t, g.nodeName))
	}

	g.deleteCR(ctx, t, g.crName)

	_, err := g.reconcile(ctx, g.eventID)
	require.NoError(t, err)

	_, uuids := getGPUReset(ctx, t, g.crName)
	assert.Equal(t, []string{replayGPUA}, uuids)
	assert.Equal(t, 1, g.state(ctx, t).EquivalenceGroups["reset-"+replayGPUA].AttemptCount)
	assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, g.nodeName))
	assert.Equal(t, []*bool{new(true)}, g.faultRemediatedWrites(g.eventID))
}
