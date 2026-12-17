// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/evaluator"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const methodPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "training"`

// The rule set is placed on TomlConfig directly. LoadTomlConfig rejects a method, so a
// production process cannot reach this code until that rejection is removed.

// TestReconciler_MethodRule_LabelChangeKeepsSessionMethod changes the label that the method rule set reads
// while the drain of the first event is still in progress. The later event of the session is not covered by
// that drain, so it selects a method, and it must select the method of the first event. The training rule
// set selects BuiltIn on pool=training. Other nodes with scheduler=slurm use the custom drain of the selector.
func TestReconciler_MethodRule_LabelChangeKeepsSessionMethod(t *testing.T) {
	setup := setupCustomDrain(t, testCustomDrainConfig("scheduler=slurm"), []config.UserNamespace{
		{Name: "*", Mode: config.ModeImmediateEvict},
	}, []config.DrainRuleSet{methodRuleSet("training", methodPoolExpression, model.DrainMethodBuiltIn)})
	createNamespace(setup.ctx, t, setup.client, "default")

	t.Run("later event keeps Custom after the pool label is added", func(t *testing.T) {
		const (
			nodeName = "method-custom-node"
			firstID  = "custom-first"
			secondID = "custom-later"
		)

		start := time.Now().Add(-time.Minute).UTC()
		prepareMethodNode(t, setup, nodeName, firstID, map[string]string{
			"scheduler":                          "slurm",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		})
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "scheduler", "slurm")

		first := createHealthEvent(healthEventOptions{
			nodeName: nodeName, eventID: firstID, nodeQuarantined: model.Quarantined, createdAt: start,
		})
		firstStore := newRecordingStore()
		err := setup.reconciler.ProcessEventGeneric(setup.ctx, first, firstStore, setup.healthEventStore, nodeName)
		require.ErrorContains(t, err, "waiting for custom drain CR to complete")

		firstDecision := decodeLatestDecision(t, firstStore.updates)
		require.Equal(t, model.DrainMethodCustom, firstDecision.Method)
		require.Equal(t, model.CustomDrainNodeSelectorRuleSet, firstDecision.RuleSet)
		require.Empty(t, firstDecision.ReusedFrom)
		requireCustomDrainCRForEvent(t, setup, nodeName, firstID)

		setNodeLabel(t, setup, nodeName, "pool", "training")
		storeMethodSession(t, setup,
			recordedSessionEvent(firstID, nodeName, start, firstDecision),
			undecidedSessionEvent(secondID, nodeName, start.Add(time.Minute)))

		second := createHealthEvent(healthEventOptions{
			nodeName:        nodeName,
			eventID:         secondID,
			nodeQuarantined: model.AlreadyQuarantined,
			createdAt:       start.Add(time.Minute),
		})
		secondStore := newRecordingStore()
		err = setup.reconciler.ProcessEventGeneric(setup.ctx, second, secondStore, setup.healthEventStore, nodeName)
		require.ErrorContains(t, err, "waiting for retry delay")

		secondDecision := decodeLatestDecision(t, secondStore.updates)
		require.Equal(t, model.DrainMethodCustom, secondDecision.Method)
		require.Equal(t, model.CustomDrainNodeSelectorRuleSet, secondDecision.RuleSet)
		require.Equal(t, firstID, secondDecision.ReusedFrom)
		requireNoCustomDrainCR(t, setup, nodeName, secondID)
	})

	t.Run("later event keeps BuiltIn after the pool label is removed", func(t *testing.T) {
		const (
			nodeName = "method-builtin-node"
			podName  = "method-builtin-pod"
			firstID  = "builtin-first"
			secondID = "builtin-later"
		)

		start := time.Now().Add(-time.Minute).UTC()
		prepareMethodNode(t, setup, nodeName, firstID, map[string]string{
			"scheduler":                          "slurm",
			"pool":                               "training",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		})
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "training")
		// The pod keeps the built-in drain of the first event in progress: no kubelet confirms its eviction.
		createPod(setup.ctx, t, setup.client, "default", podName, nodeName, v1.PodRunning, nil, nil, nil)
		require.Eventually(t, func() bool {
			pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, "default", nodeName, nil)
			return err == nil && len(pods) == 1
		}, 30*time.Second, 50*time.Millisecond, "pod should be visible to the drainer")

		first := createHealthEvent(healthEventOptions{
			nodeName: nodeName, eventID: firstID, nodeQuarantined: model.Quarantined, createdAt: start,
		})
		firstStore := newRecordingStore()
		require.Error(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, first, firstStore, setup.healthEventStore, nodeName), "the drain waits for the pod")

		firstDecision := decodeLatestDecision(t, firstStore.updates)
		require.Equal(t, model.DrainMethodBuiltIn, firstDecision.Method)
		require.Equal(t, "training", firstDecision.RuleSet)
		require.Empty(t, firstDecision.ReusedFrom)
		requireNoCustomDrainCR(t, setup, nodeName, firstID)

		removeNodeLabel(t, setup, nodeName, "pool")
		storeMethodSession(t, setup,
			recordedSessionEvent(firstID, nodeName, start, firstDecision),
			undecidedSessionEvent(secondID, nodeName, start.Add(time.Minute)))

		second := createHealthEvent(healthEventOptions{
			nodeName:        nodeName,
			eventID:         secondID,
			nodeQuarantined: model.AlreadyQuarantined,
			createdAt:       start.Add(time.Minute),
		})
		secondStore := newRecordingStore()
		require.Error(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, second, secondStore, setup.healthEventStore, nodeName), "the drain waits for the pod")

		secondDecision := decodeLatestDecision(t, secondStore.updates)
		require.Equal(t, model.DrainMethodBuiltIn, secondDecision.Method)
		require.Equal(t, "training", secondDecision.RuleSet)
		require.Equal(t, firstID, secondDecision.ReusedFrom)
		requireNoCustomDrainCR(t, setup, nodeName, secondID)
	})
}

// TestReconciler_SessionLookupFailure_CountedOnceAndDoesNotDrain checks that a quarantine session that
// cannot be read stores no decision, starts no drain, and is counted once with its own error type.
func TestReconciler_SessionLookupFailure_CountedOnceAndDoesNotDrain(t *testing.T) {
	setup := setupCustomDrainTest(t, testCustomDrainConfig(""))

	const nodeName = "session-lookup-node"

	createNode(setup.ctx, t, setup.client, nodeName)
	setup.healthEventStore.err = errors.New("injected session lookup failure")
	t.Cleanup(func() { setup.healthEventStore.err = nil })

	store := newRecordingStore()
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})

	lookupBefore := getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeQuarantineSessionLookup, nodeName)
	evaluateBefore := getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.ErrorIs(t, err, evaluator.ErrQuarantineSessionLookup)
	require.Equal(t, lookupBefore+1,
		getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeQuarantineSessionLookup, nodeName))
	require.Equal(t, evaluateBefore, getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName),
		"a session lookup failure is counted once, with its own error type")
	require.Zero(t, drainDecisionUpdateCount(store.updates))

	crs, listErr := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx,
		metav1.ListOptions{})
	require.NoError(t, listErr)
	require.Empty(t, crs.Items)
}

func methodRuleSet(name, expression, method string) config.DrainRuleSet {
	return config.DrainRuleSet{
		RuleSet: ruleset.RuleSet{
			Name: name,
			Match: ruleset.Match{All: []ruleset.Rule{{
				Kind:       ruleset.KindNode,
				Expression: expression,
			}}},
		},
		Drain: &config.DrainOutcome{Method: method},
	}
}

// prepareMethodNode creates a quarantined node whose quarantine annotation lists the first event, as
// fault-quarantine writes it.
func prepareMethodNode(t *testing.T, setup *testSetup, nodeName, firstID string, labels map[string]string) {
	t.Helper()

	annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: firstID, NodeName: nodeName}})
	require.NoError(t, err)
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, labels, map[string]string{
		common.QuarantineHealthEventAnnotationKey: annotationValue,
	})
}

// storeMethodSession stores the first event of the session and the later event under test. The later event
// is only in the session read, so the lookup of the first event by id still returns one event.
func storeMethodSession(t *testing.T, setup *testSetup, first, later datastore.HealthEventWithStatus) {
	t.Helper()

	setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{first}
	setup.healthEventStore.sessionOnlyEvents = []datastore.HealthEventWithStatus{later}

	t.Cleanup(func() {
		setup.healthEventStore.healthEvents = nil
		setup.healthEventStore.sessionOnlyEvents = nil
	})
}

// recordedSessionEvent is the stored first event of the session. Its drain is still in progress, so it
// does not cover the later event.
func recordedSessionEvent(id, nodeName string, createdAt time.Time,
	decision datastore.DrainDecision) datastore.HealthEventWithStatus {
	return datastore.HealthEventWithStatus{
		CreatedAt:   createdAt,
		HealthEvent: &protos.HealthEvent{Id: id, NodeName: nodeName},
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined:        ptr.To(datastore.Quarantined),
			UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusInProgress},
			DrainDecision:          &decision,
		},
		RawEvent: datastore.Event{"_id": id},
	}
}

// undecidedSessionEvent is the stored later event of the session, as the datastore holds it while node-drainer
// processes it: AlreadyQuarantined, with no decision yet.
func undecidedSessionEvent(id, nodeName string, createdAt time.Time) datastore.HealthEventWithStatus {
	return datastore.HealthEventWithStatus{
		CreatedAt:   createdAt,
		HealthEvent: &protos.HealthEvent{Id: id, NodeName: nodeName},
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined:        ptr.To(datastore.AlreadyQuarantined),
			UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusInProgress},
		},
		RawEvent: datastore.Event{"_id": id},
	}
}

func setNodeLabel(t *testing.T, setup *testSetup, nodeName, key, value string) {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	if node.Labels == nil {
		node.Labels = map[string]string{}
	}

	node.Labels[key] = value
	_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	waitForCachedNodeLabel(t, setup.informersInstance, nodeName, key, value)
}

func requireCustomDrainCRForEvent(t *testing.T, setup *testSetup, nodeName, eventID string) {
	t.Helper()

	crName := customdrain.GenerateCRName(nodeName, eventID)
	require.Eventually(t, func() bool {
		_, err := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").Get(
			setup.ctx, crName, metav1.GetOptions{})

		return err == nil
	}, 10*time.Second, 200*time.Millisecond, "DrainRequest %s should be created", crName)
}

func requireNoCustomDrainCR(t *testing.T, setup *testSetup, nodeName, eventID string) {
	t.Helper()

	crName := customdrain.GenerateCRName(nodeName, eventID)
	_, err := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").Get(
		setup.ctx, crName, metav1.GetOptions{})
	require.Error(t, err, "DrainRequest %s should not be created", crName)
}
