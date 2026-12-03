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
	"encoding/json"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	// stopPoolExpression matches only a node whose pool label is quarantine-only.
	stopPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`
	// stopBrokenExpression fails on every node that has no pool label.
	stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`
)

// The rule sets below are placed on TomlConfig directly. LoadTomlConfig still rejects
// ruleSets, so a production process cannot reach this code until that rejection is removed.

func TestReconciler_StopRule_MatchDoesNotDrain(t *testing.T) {
	setup := setupStopTest(t, "stop-match", stopPoolExpression)
	createNamespace(setup.ctx, t, setup.client, "app-ns")

	t.Run("sets drain-stopped and does not evict", func(t *testing.T) {
		nodeName := "stop-match-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
		matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "stop-match")

		require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))
		require.Equal(t, datastore.Stopped, latestEvictionStatus(t, store.updates))
		requireStopDecision(t, store.updates, "stop-match")
		requireAtomicStopWrite(t, store)
		require.Equal(t, matchesBefore+1, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "stop-match"))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)

		require.Eventually(t, func() bool {
			return gaugeVecHasSeries(metrics.CurrentDrainStoppedNodes, nodeName)
		}, 10*time.Second, 50*time.Millisecond, "the informer sets the drain-stopped gauge from the label")
	})

	t.Run("partial stop keeps scope without counting a partial drain", func(t *testing.T) {
		const (
			nodeName   = "partial-stop-node"
			entityType = "GPU_UUID"
			entityID   = "GPU-0"
		)

		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		metrics.EnablePartialDrainEntityMetric()
		partialBefore := getCounterVecValue(t, metrics.PartialDrains, nodeName, entityType, entityID)
		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{
			nodeName:          nodeName,
			nodeQuarantined:   model.Quarantined,
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			entitiesImpacted: []*protos.Entity{{
				EntityType:  entityType,
				EntityValue: entityID,
			}},
		})

		require.NoError(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, event, store, setup.healthEventStore, nodeName))

		recorded := latestDecisionMap(t, store.updates)
		require.Equal(t, map[string]any{"entitytype": entityType, "entityvalue": entityID}, recorded["scope"])
		require.Equal(t, partialBefore,
			getCounterVecValue(t, metrics.PartialDrains, nodeName, entityType, entityID),
			"a stop drains no entity")
	})

	t.Run("restores Stopped from a recorded stop", func(t *testing.T) {
		nodeName := "stop-restore-node"
		earlierID := nodeName + "-earlier"
		annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: earlierID, NodeName: nodeName}})
		require.NoError(t, err)
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.DrainStoppedLabelValue),
		}, map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
			HealthEvent: &protos.HealthEvent{Id: earlierID, NodeName: nodeName},
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptrStatus(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
				DrainDecision:          &datastore.DrainDecision{Method: model.DrainMethodBuiltIn},
			},
		}}
		t.Cleanup(func() {
			setup.healthEventStore.healthEvents = nil
		})

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.AlreadyQuarantined})
		event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &protos.DrainDecision{
			RuleSet: "stop-match",
			Stopped: true,
		}

		require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Equal(t, datastore.Stopped, latestEvictionStatus(t, store.updates))
		require.Zero(t, drainDecisionUpdateCount(store.updates), "the recorded decision must not be replaced")
		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("retries a failed stop write", func(t *testing.T) {
		nodeName := "stop-write-retry-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
		failingStore := &failDrainDecisionStore{mockDataStore: &mockDataStore{}}

		err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, failingStore, setup.healthEventStore, nodeName)
		require.ErrorContains(t, err, "injected drain decision write failure")
		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)

		retryStore := newRecordingStore()
		retryEvent := createHealthEvent(healthEventOptions{
			nodeName: nodeName, nodeQuarantined: model.Quarantined,
		})
		require.NoError(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, retryEvent, retryStore, setup.healthEventStore, nodeName))
		require.Equal(t, datastore.Stopped, latestEvictionStatus(t, retryStore.updates))
		requireAtomicStopWrite(t, retryStore)
	})

	t.Run("does not drain after losing the stop decision race", func(t *testing.T) {
		nodeName := "stop-lost-race-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		store := &decisionAlreadyRecordedStore{mockDataStore: &mockDataStore{}}
		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})

		err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
		require.ErrorContains(t, err, "already recorded")
		require.Len(t, store.decisionFilters, 1)
		require.Nil(t, store.decisionFilters[0]["healtheventstatus.draindecision"])
		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("covered decision winner advances the transient stop label", func(t *testing.T) {
		nodeName := "stop-covered-race-node"
		earlierID := nodeName + "-earlier"
		earlierEvent := &protos.HealthEvent{
			Id: earlierID, NodeName: nodeName, Agent: "earlier", CheckName: "earlier-check",
		}
		annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{earlierEvent})
		require.NoError(t, err)

		prepareStopNode(t, setup, nodeName, map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.DrainStoppedLabelValue),
		}, map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
		waitForNodeInInformer(t, setup.informersInstance, nodeName)

		setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
			HealthEvent: earlierEvent,
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptrStatus(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
				DrainDecision:          &datastore.DrainDecision{Method: model.DrainMethodBuiltIn},
			},
		}}
		t.Cleanup(func() {
			setup.healthEventStore.healthEvents = nil
		})

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{
			nodeName: nodeName, eventID: nodeName + "-current", nodeQuarantined: model.AlreadyQuarantined,
		})
		require.NoError(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Equal(t, datastore.AlreadyDrained, latestEvictionStatus(t, store.updates))
		require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName))
		decision := latestDecisionMap(t, store.updates)
		require.Empty(t, decision["method"])
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("unrelated terminal covered event keeps a later stop label", func(t *testing.T) {
		nodeName := "stop-covered-retry-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.DrainStoppedLabelValue),
		}, nil)
		waitForNodeInInformer(t, setup.informersInstance, nodeName)

		event := createHealthEvent(healthEventOptions{
			nodeName: nodeName, nodeQuarantined: model.Quarantined,
		})
		status := event["healtheventstatus"].(*protos.HealthEventStatus)
		status.UserPodsEvictionStatus.Status = string(model.AlreadyDrained)
		status.DrainDecision = &protos.DrainDecision{}
		store := newRecordingStore()

		require.NoError(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Empty(t, store.updates)
		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("after a completed drain is not AlreadyDrained", func(t *testing.T) {
		nodeName := "stop-after-drain-node"
		earlierID := nodeName + "-earlier"
		annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: earlierID, NodeName: nodeName}})
		require.NoError(t, err)

		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.DrainSucceededLabelValue),
		}, map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
			HealthEvent: &protos.HealthEvent{Id: earlierID, NodeName: nodeName},
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptrStatus(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
				DrainDecision:          &datastore.DrainDecision{Method: model.DrainMethodBuiltIn},
			},
		}}
		t.Cleanup(func() {
			setup.healthEventStore.healthEvents = nil
		})

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{
			nodeName: nodeName, nodeQuarantined: model.AlreadyQuarantined,
		})

		require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Equal(t, datastore.Stopped, latestEvictionStatus(t, store.updates))
		require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("while another event is draining keeps the draining label", func(t *testing.T) {
		nodeName := "stop-while-draining-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.DrainingLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})

		require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName))

		require.Equal(t, datastore.Stopped, latestEvictionStatus(t, store.updates))
		require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName))
		requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
	})

	t.Run("later event drains after the node stops matching", func(t *testing.T) {
		const nodeName = "stop-then-drain-node"

		firstEventID := nodeName + "-first"
		laterEventID := nodeName + "-later"
		prepareStopNode(t, setup, nodeName, map[string]string{
			"pool":                               "quarantine-only",
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")

		stopStore := newRecordingStore()
		stopEvent := createHealthEvent(healthEventOptions{
			nodeName: nodeName, eventID: firstEventID, nodeQuarantined: model.Quarantined,
		})
		require.NoError(t, setup.reconciler.ProcessEventGeneric(
			setup.ctx, stopEvent, stopStore, setup.healthEventStore, nodeName))
		require.Equal(t, statemanager.DrainStoppedLabelValue, nodeStateLabel(t, setup, nodeName))

		drainEvent := createHealthEvent(healthEventOptions{
			nodeName: nodeName, eventID: laterEventID, nodeQuarantined: model.AlreadyQuarantined,
		})
		stopHealthEvent := stopEvent["healthevent"].(*protos.HealthEvent)
		stopHealthEvent.CheckName = "first-check"
		drainHealthEvent := drainEvent["healthevent"].(*protos.HealthEvent)
		drainHealthEvent.CheckName = "later-check"
		annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{
			stopHealthEvent,
			drainHealthEvent,
		})
		require.NoError(t, err)
		require.Contains(t, annotationValue, firstEventID)
		require.Contains(t, annotationValue, laterEventID)

		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		require.NoError(t, err)
		delete(node.Labels, "pool")
		node.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue}
		_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
		require.NoError(t, err)
		waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "")

		setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
			HealthEvent: stopHealthEvent,
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptrStatus(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.Stopped},
				DrainDecision:          &datastore.DrainDecision{RuleSet: "stop-match", Stopped: true},
			},
		}}
		t.Cleanup(func() {
			setup.healthEventStore.healthEvents = nil
		})

		drainStore := newRecordingStore()
		err = setup.reconciler.ProcessEventGeneric(
			setup.ctx, drainEvent, drainStore, setup.healthEventStore, nodeName)
		require.ErrorContains(t, err, "requeuing")
		require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName))
		requireBuiltInDecision(t, drainStore.updates)
	})

	t.Run("no match drains the node", func(t *testing.T) {
		nodeName := "stop-no-match-node"
		prepareStopNode(t, setup, nodeName, map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}, nil)
		waitForNodeInInformer(t, setup.informersInstance, nodeName)

		store := newRecordingStore()
		event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
		matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "stop-match")

		err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
		require.Error(t, err)
		require.ErrorContains(t, err, "requeuing")

		require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName))
		require.Equal(t, matchesBefore, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "stop-match"),
			"a node outside the stop rule does not count as a win")
		requireBuiltInDecision(t, store.updates)
		require.Eventually(t, func() bool {
			pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "stop-pod-"+nodeName, metav1.GetOptions{})

			return getErr == nil && pod.DeletionTimestamp != nil
		}, 10*time.Second, 100*time.Millisecond, "a node that no stop rule matches is drained")
	})
}

func TestReconciler_StopRule_EvaluationErrorDoesNotDrain(t *testing.T) {
	const ruleName = "stop-broken"

	setup := setupStopTest(t, ruleName, stopBrokenExpression)
	createNamespace(setup.ctx, t, setup.client, "app-ns")

	nodeName := "stop-error-node"
	prepareStopNode(t, setup, nodeName, map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}, nil)
	waitForNodeInInformer(t, setup.informersInstance, nodeName)

	errorsBefore := ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName)
	store := newRecordingStore()
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	require.ErrorContains(t, err, ruleName)

	require.Equal(t, statemanager.QuarantinedLabelValue, nodeStateLabel(t, setup, nodeName))
	require.Zero(t, drainDecisionUpdateCount(store.updates))
	require.Equal(t, errorsBefore+1, ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName))
	requirePodNotEvicted(t, setup, "stop-pod-"+nodeName)
}

func setupStopTest(t *testing.T, ruleName, expression string) *testSetup {
	t.Helper()

	return setupConfiguredTest(t, config.TomlConfig{
		EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:              "kube-*",
		DeleteAfterTimeoutMinutes:     5,
		NotReadyTimeoutMinutes:        2,
		UserNamespaces:                []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
		RuleSets:                      []config.DrainRuleSet{stopRuleSet(ruleName, expression)},
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}, false)
}

func stopRuleSet(name, expression string) config.DrainRuleSet {
	return config.DrainRuleSet{
		RuleSet: ruleset.RuleSet{
			Name: name,
			Match: ruleset.Match{All: []ruleset.Rule{{
				Kind:       ruleset.KindNode,
				Expression: expression,
			}}},
		},
		Drain: &config.DrainOutcome{Stop: ruleset.Stop{Stop: true}},
	}
}

func prepareStopNode(t *testing.T, setup *testSetup, nodeName string, labels, annotations map[string]string) {
	t.Helper()

	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, labels, annotations)
	createPod(setup.ctx, t, setup.client, "app-ns", "stop-pod-"+nodeName, nodeName, v1.PodRunning, nil, nil, nil)
	require.Eventually(t, func() bool {
		pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, "app-ns", nodeName, nil)

		return err == nil && len(pods) == 1
	}, 30*time.Second, 50*time.Millisecond, "pod should be visible to the drainer")
}

func requirePodNotEvicted(t *testing.T, setup *testSetup, podName string) {
	t.Helper()

	require.Never(t, func() bool {
		pod, err := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, podName, metav1.GetOptions{})

		return err != nil || pod.DeletionTimestamp != nil
	}, 2*time.Second, 100*time.Millisecond, "a stopped node must not have its pods evicted")
}

func newRecordingStore() *recordingDataStore {
	return &recordingDataStore{mockDataStore: &mockDataStore{}}
}

func requireBuiltInDecision(t *testing.T, updates []map[string]any) {
	t.Helper()

	decision := decodeLatestDecision(t, updates)
	require.Equal(t, model.DrainMethodBuiltIn, decision.Method)
	require.False(t, decision.Stopped)
}

func requireStopDecision(t *testing.T, updates []map[string]any, ruleSet string) {
	t.Helper()

	decision := decodeLatestDecision(t, updates)
	require.True(t, decision.Stopped)
	require.Equal(t, ruleSet, decision.RuleSet)
	require.Empty(t, decision.Method)
	require.Nil(t, decision.Scope)
}

func requireAtomicStopWrite(t *testing.T, store *recordingDataStore) {
	t.Helper()

	require.Len(t, store.updates, 1)
	require.Len(t, store.filters, 1)
	require.Contains(t, store.filters[0], "healtheventstatus.draindecision")
	require.Nil(t, store.filters[0]["healtheventstatus.draindecision"])

	setMap, ok := store.updates[0]["$set"].(map[string]any)
	require.True(t, ok)
	require.Contains(t, setMap, "healtheventstatus.userpodsevictionstatus")
	require.Contains(t, setMap, "healtheventstatus.draindecision")
}

// decodeLatestDecision decodes the last decision write into the store type.
func decodeLatestDecision(t *testing.T, updates []map[string]any) datastore.DrainDecision {
	t.Helper()

	raw, err := json.Marshal(latestDecisionMap(t, updates))
	require.NoError(t, err)

	var decision datastore.DrainDecision
	require.NoError(t, json.Unmarshal(raw, &decision))

	return decision
}

func ptrStatus(status datastore.Status) *datastore.Status {
	return &status
}

func ruleSetCounter(t *testing.T, metricName, ruleSet string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}

		for _, metric := range family.GetMetric() {
			var service, name string

			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "service":
					service = label.GetValue()
				case "rule_set":
					name = label.GetValue()
				}
			}

			if service == "node-drainer" && name == ruleSet {
				return metric.GetCounter().GetValue()
			}
		}
	}

	return 0
}
