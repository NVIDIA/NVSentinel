// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const (
	testNamespace = "default"
	testPod       = "slurmd-0"
	testNode      = "node-1"
	testDrain     = "[HC] GPU ECC"
)

func heldDrain() *pb.HealthEvent {
	return &pb.HealthEvent{
		Version:          1,
		Agent:            "slurm-drain-monitor",
		ComponentClass:   "NODE",
		CheckName:        "SlurmHealthCheck",
		NodeName:         testNode,
		IsFatal:          true,
		EntitiesImpacted: []*pb.Entity{{EntityType: "v1/Pod", EntityValue: testNamespace + "/" + testPod}},
	}
}

// quarantineAnnotations returns the annotations fault-quarantine writes for the events.
func quarantineAnnotations(t *testing.T, events ...*pb.HealthEvent) map[string]string {
	t.Helper()

	value, err := json.Marshal(events)
	require.NoError(t, err)

	return map[string]string{"quarantineHealthEvent": string(value)}
}

func createNode(t *testing.T, setup *testSetup, annotations map[string]string) {
	t.Helper()
	require.NoError(t, setup.k8sClient.Create(setup.ctx, &corev1.Node{Name: testNode, Annotations: annotations}))
}

func releaseNode(t *testing.T, setup *testSetup) {
	t.Helper()

	node := &corev1.Node{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: testNode}, node))
	node.Annotations = nil
	require.NoError(t, setup.k8sClient.Update(setup.ctx, node))
}

func setDrainReason(t *testing.T, setup *testSetup, message string) {
	t.Helper()

	pod := &corev1.Pod{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx,
		types.NamespacedName{Namespace: testNamespace, Name: testPod}, pod))

	pod.Status.Conditions = nil
	if message != "" {
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: "SlurmNodeStateDrain", Status: corev1.ConditionTrue, Message: message},
		}
	}

	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, pod))
}

// setupDrainedPod reports an external drain of the test pod and clears the recorded calls.
func setupDrainedPod(t *testing.T, annotations map[string]string) (*testSetup, *mockDrainPublisher) {
	t.Helper()

	mockPub := &mockDrainPublisher{}
	setup := setupTest(t, defaultPatterns(), mockPub)

	createNode(t, setup, annotations)
	createPodWithDrainCondition(t, setup, testNamespace, testPod, testNode, testDrain)

	_, err := reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err)
	require.Len(t, mockPub.getCalls(), 1)
	require.False(t, mockPub.getCalls()[0].IsHealthy)
	mockPub.reset()

	return setup, mockPub
}

func requireHeld(t *testing.T, setup *testSetup, mockPub *mockDrainPublisher, step string) {
	t.Helper()

	res, err := reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err, step)
	assert.Empty(t, mockPub.getCalls(), step)
	assert.Positive(t, res.RequeueAfter, "%s: the monitor must check the quarantine again", step)
}

func requireHealthy(t *testing.T, setup *testSetup, mockPub *mockDrainPublisher) {
	t.Helper()

	res, err := reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err)
	assert.Zero(t, res.RequeueAfter)

	calls := mockPub.getCalls()
	require.Len(t, calls, 1)
	assert.True(t, calls[0].IsHealthy)
	assert.Equal(t, testNode, calls[0].NodeName)
	assert.Equal(t, testPod, calls[0].PodName)
	require.Len(t, calls[0].Reasons, 1)
	assert.Equal(t, "SlurmHealthCheck", calls[0].Reasons[0].CheckName)
	mockPub.reset()
}

// The drain that NVSentinel runs rewrites the Slurm reason, deletes the slurmd pod, and the NodeSet creates a new one.
// None of these steps repairs the node.
func TestReconciler_OwnDrain_HoldsUntilNodeIsReleased(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, quarantineAnnotations(t, heldDrain()))

	setDrainReason(t, setup, "slurm-operator: Pod is terminating")
	requireHeld(t, setup, mockPub, "reason rewritten by the preStop hook")

	setDrainReason(t, setup, "")
	requireHeld(t, setup, mockPub, "condition removed after the operator took the drain over")

	forceDeletePod(t, setup, testNamespace, testPod)
	requireHeld(t, setup, mockPub, "pod deleted")

	createPodWithDrainCondition(t, setup, testNamespace, testPod, testNode, "slurm-operator: node cordoned")
	requireHeld(t, setup, mockPub, "replacement pod drained by the operator")

	setDrainReason(t, setup, "Not responding")
	requireHeld(t, setup, mockPub, "replacement pod with a reason that no pattern matches")

	releaseNode(t, setup)
	requireHealthy(t, setup, mockPub)

	_, err := reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err)
	assert.Empty(t, mockPub.getCalls(), "the released drain must not be reported again")
}

// The work queue can merge the deletion and the creation of a pod with the same name into one reconcile.
func TestReconciler_OwnDrain_ReplacementPodWithoutConditionIsNotRecovery(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, quarantineAnnotations(t, heldDrain()))

	forceDeletePod(t, setup, testNamespace, testPod)
	createPodWithDrainCondition(t, setup, testNamespace, testPod, testNode, testDrain)
	setDrainReason(t, setup, "")

	requireHeld(t, setup, mockPub, "replacement pod without a drain condition")
}

func TestReconciler_OwnDrain_TerminatingPodWithoutConditionIsNotRecovery(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, quarantineAnnotations(t, heldDrain()))

	pod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: testNamespace, Name: testPod}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, key, pod))
	require.NoError(t, setup.k8sClient.Delete(setup.ctx, pod))
	require.NoError(t, setup.k8sClient.Get(setup.ctx, key, pod), "the pod must stay in its grace period")
	require.NotNil(t, pod.DeletionTimestamp)

	setDrainReason(t, setup, "")
	requireHeld(t, setup, mockPub, "terminating pod without a drain condition")
}

func TestReconciler_ExternalDrainClearedOnQuarantinedNode_PublishesHealthy(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, quarantineAnnotations(t, heldDrain()))

	setDrainReason(t, setup, "")
	requireHealthy(t, setup, mockPub)
}

func TestReconciler_SameDrainOnReplacementPod(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, quarantineAnnotations(t, heldDrain()))

	forceDeletePod(t, setup, testNamespace, testPod)
	requireHeld(t, setup, mockPub, "pod deleted")

	createPodWithDrainCondition(t, setup, testNamespace, testPod, testNode, testDrain)

	_, err := reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err)
	assert.Empty(t, mockPub.getCalls(), "the quarantine already holds this drain")

	forceDeletePod(t, setup, testNamespace, testPod)
	requireHeld(t, setup, mockPub, "replacement pod deleted")

	releaseNode(t, setup)
	createPodWithDrainCondition(t, setup, testNamespace, testPod, testNode, testDrain)

	_, err = reconcile(t, setup, testNamespace, testPod)
	require.NoError(t, err)

	calls := mockPub.getCalls()
	require.Len(t, calls, 2, "a drain after the release is a new fault")
	assert.True(t, calls[0].IsHealthy)
	assert.False(t, calls[1].IsHealthy)
}

// A NodeSet can create the replacement pod on a different node. Each node then has its own drain.
func TestReconciler_ReplacementPodOnOtherNode(t *testing.T) {
	const otherNode = "node-2"

	tests := map[string]struct {
		annotations map[string]string
		message     string
		// published lists the events of the first reconcile after the move, as node name and health.
		published map[string]bool
	}{
		"same drain, old node quarantined": {
			annotations: quarantineAnnotations(t, heldDrain()),
			message:     testDrain,
			published:   map[string]bool{otherNode: false},
		},
		"different drain, old node quarantined": {
			annotations: quarantineAnnotations(t, heldDrain()),
			message:     "[HC] disk",
			published:   map[string]bool{otherNode: false},
		},
		"no drain, old node quarantined": {
			annotations: quarantineAnnotations(t, heldDrain()),
			message:     "slurm-operator: node cordoned",
			published:   map[string]bool{},
		},
		"same drain, old node not quarantined": {
			message:   testDrain,
			published: map[string]bool{testNode: true, otherNode: false},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			setup, mockPub := setupDrainedPod(t, tt.annotations)

			forceDeletePod(t, setup, testNamespace, testPod)
			createPodWithDrainCondition(t, setup, testNamespace, testPod, otherNode, tt.message)

			_, err := reconcile(t, setup, testNamespace, testPod)
			require.NoError(t, err)

			published := map[string]bool{}
			for _, call := range mockPub.getCalls() {
				published[call.NodeName] = call.IsHealthy
			}

			assert.Equal(t, tt.published, published)
			assert.Len(t, mockPub.getCalls(), len(tt.published))
			mockPub.reset()

			if tt.annotations == nil {
				return
			}

			requireHeld(t, setup, mockPub, "old node still quarantined")
			releaseNode(t, setup)
			requireHealthy(t, setup, mockPub)

			res, err := reconcile(t, setup, testNamespace, testPod)
			require.NoError(t, err)
			assert.Zero(t, res.RequeueAfter)
			assert.Empty(t, mockPub.getCalls(), "each drain must be reported once")
		})
	}
}

// fault-quarantine still reads the old format of its annotation, which holds one event in place of an array.
func TestReconciler_PodDeleted_OldQuarantineFormat(t *testing.T) {
	oldFormat := func(event *pb.HealthEvent) map[string]string {
		value, err := json.Marshal(event)
		require.NoError(t, err)

		return map[string]string{"quarantineHealthEvent": string(value)}
	}

	t.Run("held for this drain", func(t *testing.T) {
		setup, mockPub := setupDrainedPod(t, oldFormat(heldDrain()))

		forceDeletePod(t, setup, testNamespace, testPod)
		requireHeld(t, setup, mockPub, "pod deleted")
	})

	t.Run("fault of another monitor", func(t *testing.T) {
		otherAgent := heldDrain()
		otherAgent.Agent = "gpu-health-monitor"

		setup, mockPub := setupDrainedPod(t, oldFormat(otherAgent))

		forceDeletePod(t, setup, testNamespace, testPod)
		requireHealthy(t, setup, mockPub)
	})
}

func TestReconciler_PodDeleted_NotHeldForThisDrain_PublishesHealthy(t *testing.T) {
	otherAgent := heldDrain()
	otherAgent.Agent = "gpu-health-monitor"

	otherCheck := heldDrain()
	otherCheck.CheckName = "SlurmOtherCheck"

	otherPod := heldDrain()
	otherPod.EntitiesImpacted[0].EntityValue = testNamespace + "/slurmd-1"

	dryRun := quarantineAnnotations(t, heldDrain())
	dryRun["quarantineHealthEventDryRun"] = "True"

	tests := map[string]map[string]string{
		"node not quarantined":     nil,
		"empty quarantine":         {"quarantineHealthEvent": "[]"},
		"fault of another monitor": quarantineAnnotations(t, otherAgent),
		"fault of another check":   quarantineAnnotations(t, otherCheck),
		"fault of another pod":     quarantineAnnotations(t, otherPod),
		"quarantine in dry run":    dryRun,
	}

	for name, annotations := range tests {
		t.Run(name, func(t *testing.T) {
			setup, mockPub := setupDrainedPod(t, annotations)

			forceDeletePod(t, setup, testNamespace, testPod)
			requireHealthy(t, setup, mockPub)
		})
	}
}

func TestReconciler_PodDeleted_UnreadableQuarantine_RetriesWithoutPublish(t *testing.T) {
	setup, mockPub := setupDrainedPod(t, map[string]string{"quarantineHealthEvent": "{not json"})

	forceDeletePod(t, setup, testNamespace, testPod)

	_, err := reconcile(t, setup, testNamespace, testPod)
	require.Error(t, err)
	assert.Empty(t, mockPub.getCalls())

	releaseNode(t, setup)
	requireHealthy(t, setup, mockPub)
}
