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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// These tests drive the stop rule sets through the reconciler against envtest, so the label
// compare-and-set, the live Node read and the attempt counter are the real ones.

const remediationOffLabelKey = "example.com/remediation"

// remediationOffLabels are the node labels that remediationOffRuleSet matches.
var remediationOffLabels = map[string]string{remediationOffLabelKey: "off"}

func stopRuleSet(name, kind, expression string) config.RemediationRuleSet {
	return config.RemediationRuleSet{
		RuleSet: ruleset.RuleSet{
			Name:  name,
			Match: ruleset.Match{All: []ruleset.Rule{{Kind: kind, Expression: expression}}},
		},
		Remediation: &config.RemediationOutcome{Stop: ruleset.Stop{Stop: true}},
	}
}

// remediationOffRuleSet stops remediation on a node labelled example.com/remediation=off.
func remediationOffRuleSet() config.RemediationRuleSet {
	return stopRuleSet("remediation-off", ruleset.KindNode,
		`"example.com/remediation" in node.metadata.labels && node.metadata.labels["example.com/remediation"] == "off"`)
}

// stopTestStore records what the reconciler writes to the status of each event.
type stopTestStore struct {
	*MockHealthEventStore
	decisions  map[string]datastore.RemediationDecision
	remediated map[string]bool
}

func newStopTestStore() *stopTestStore {
	store := &stopTestStore{
		MockHealthEventStore: &MockHealthEventStore{},
		decisions:            map[string]datastore.RemediationDecision{},
		remediated:           map[string]bool{},
	}
	store.UpdateHealthEventStatusFn = func(_ context.Context, id string, status datastore.HealthEventStatus) error {
		if status.RemediationDecision != nil {
			store.decisions[id] = *status.RemediationDecision
		}

		if status.FaultRemediated != nil {
			store.remediated[id] = *status.FaultRemediated
		}

		return nil
	}

	return store
}

// newStopReconciler builds a reconciler with the given rule sets compiled, as the initializer does.
func newStopReconciler(t *testing.T, maxAttempts int, enableLogCollector bool,
	ruleSets ...config.RemediationRuleSet) (*FaultRemediationReconciler, *MockChangeStreamWatcher, *stopTestStore) {
	t.Helper()

	remediationClient, err := remediation.NewRemediationClient(ctrlRuntimeClient, false, config.TomlConfig{
		Template:               config.Template{MountPath: "./templates"},
		RemediationActions:     restartRemediationActions,
		MaxRemediationAttempts: maxAttempts,
	})
	require.NoError(t, err)

	evaluator, err := ruleset.Compile(ruleSets)
	require.NoError(t, err)

	store := newStopTestStore()
	watcher := NewMockChangeStreamWatcher()

	cfg := ReconcilerConfig{
		RemediationClient:  remediationClient,
		EnableLogCollector: enableLogCollector,
		StateManager:       statemanager.NewStateManager(testClient),
		NodeReader:         ctrlRuntimeAPIReader,
		UpdateMaxRetries:   3,
		UpdateRetryDelay:   100 * time.Millisecond,
		RuleSets:           evaluator,
	}

	return NewFaultRemediationReconciler(nil, watcher, store, cfg, false), watcher, store
}

// prepareStopNode creates a quarantined and drained node with the given labels, and deletes it
// when the test ends.
func prepareStopNode(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName string,
	nodeLabels map[string]string) {
	t.Helper()

	createTestNode(ctx, nodeName, quarantinedNodeAnnotations(nodeName), nodeLabels)
	t.Cleanup(func() {
		require.NoError(t, testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{}))
	})
	applyQuarantineLabels(ctx, t, r, nodeName)
}

func reconcileStopEvent(ctx context.Context, r *FaultRemediationReconciler, event datastore.Event,
	eventID string) (ctrl.Result, error) {
	eventToken := datastore.EventWithToken{
		Event:       map[string]any(event),
		ResumeToken: []byte(eventID),
	}

	return r.reconcileEvent(ctx, &eventToken)
}

// withRecordedDecision returns the event with a remediation decision in its status, as a pass that
// reads the event after the decision was stored sees it.
func withRecordedDecision(event datastore.Event, decision map[string]any) datastore.Event {
	status := event["fullDocument"].(map[string]any)["healtheventstatus"].(map[string]any)
	status["remediationdecision"] = decision

	return event
}

func removeNodeLabel(ctx context.Context, t *testing.T, nodeName, key string) {
	t.Helper()

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"labels": map[string]any{key: nil}},
	})
	require.NoError(t, err)

	_, err = testClient.CoreV1().Nodes().Patch(ctx, nodeName, types.MergePatchType, patch, metav1.PatchOptions{})
	require.NoError(t, err)
}

func attemptCount(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName string) int {
	t.Helper()

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	return state.EquivalenceGroups["restart"].AttemptCount
}

func TestStopRule_MatchStopsRemediation(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-match"
	eventID := "stop-rule-match-event"
	r, watcher, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

	result, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.NoError(t, err)
	assert.True(t, result.IsZero())

	assert.Equal(t, string(statemanager.RemediationStoppedLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Empty(t, currentCR(ctx, t, r, nodeName), "a stop creates no CR")
	assert.Zero(t, attemptCount(ctx, t, r, nodeName), "a stop is not a remediation attempt")
	assert.Equal(t, datastore.RemediationDecision{RuleSet: "remediation-off", Stopped: true}, store.decisions[eventID])
	assert.Equal(t, map[string]bool{eventID: false}, store.remediated, "a stop closes the event as not remediated")
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.EventsProcessed.WithLabelValues(metrics.CRStatusStopped, nodeName)), 0)

	_, markProcessedCount, _, _ := watcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestStopRule_NoMatchRemediates(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-no-match"
	eventID := "stop-rule-no-match-event"
	r, _, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, map[string]string{"test": "label"})

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.NoError(t, err)

	assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.NotEmpty(t, currentCR(ctx, t, r, nodeName))
	assert.Equal(t, datastore.RemediationDecision{Action: "RESTART_BM"}, store.decisions[eventID])
	assert.Equal(t, map[string]bool{eventID: true}, store.remediated)
}

// TestStopRule_EvaluationErrorRetries uses a rule that reads a label without testing for the key,
// so it fails on a node that does not have the label. Nothing is recorded and nothing changes, so
// the retry evaluates the rule sets again.
func TestStopRule_EvaluationErrorRetries(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-eval-error"
	eventID := "stop-rule-eval-error-event"
	r, watcher, store := newStopReconciler(t, 1, false,
		stopRuleSet("missing-label", ruleset.KindNode, `node.metadata.labels["example.com/missing"] == "off"`))
	prepareStopNode(ctx, t, r, nodeName, map[string]string{"test": "label"})

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.Error(t, err)
	assert.ErrorContains(t, err, "missing-label")

	assert.Equal(t, string(statemanager.DrainSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Empty(t, currentCR(ctx, t, r, nodeName))
	assert.Zero(t, attemptCount(ctx, t, r, nodeName), "an evaluation error is not a remediation attempt")
	assert.Empty(t, store.decisions, "an evaluation error records no decision")
	assert.Empty(t, store.remediated)
	assert.InDelta(t, 1, testutil.ToFloat64(
		metrics.ProcessingErrors.WithLabelValues("rule_set_evaluation_error", nodeName)), 0)

	_, markProcessedCount, _, _ := watcher.GetCallCounts()
	assert.Zero(t, markProcessedCount)
}

// TestStopRule_KeepsLaterLabelOfAnotherEvent covers a stop for an event after another event of the
// session has already moved the node past drain-succeeded. The stop is recorded on the event, and
// the label of the other event stays.
func TestStopRule_KeepsLaterLabelOfAnotherEvent(t *testing.T) {
	for _, label := range []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediatingLabelValue,
		statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue,
	} {
		t.Run(string(label), func(t *testing.T) {
			ctx := t.Context()
			nodeName := "stop-rule-later-" + string(label)
			eventID := nodeName + "-event"
			r, _, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
			prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

			// The other event moves the label as performRemediation does: remediating first.
			for _, step := range []statemanager.NVSentinelStateLabelValue{statemanager.RemediatingLabelValue, label} {
				_, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName, step, false)
				require.NoError(t, err)
			}

			_, err := reconcileStopEvent(ctx, r,
				createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
			require.NoError(t, err)

			assert.Equal(t, string(label), nodeStateLabel(ctx, t, nodeName))
			assert.Empty(t, currentCR(ctx, t, r, nodeName))
			assert.Equal(t, datastore.RemediationDecision{RuleSet: "remediation-off", Stopped: true},
				store.decisions[eventID])
			assert.Equal(t, map[string]bool{eventID: false}, store.remediated)
		})
	}
}

// TestStopRule_DoesNotCountAsAttempt caps the group at one attempt. The stop of the first event must
// leave that attempt for the second event, which the rule sets no longer stop.
func TestStopRule_DoesNotCountAsAttempt(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-attempts"
	r, _, store := newStopReconciler(t, 1, false, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent("stopped-event", nodeName, protos.RecommendedAction_RESTART_BM), "stopped-event")
	require.NoError(t, err)
	require.Equal(t, string(statemanager.RemediationStoppedLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Zero(t, attemptCount(ctx, t, r, nodeName))

	removeNodeLabel(ctx, t, nodeName, remediationOffLabelKey)

	_, err = reconcileStopEvent(ctx, r,
		createQuarantineEvent("remediated-event", nodeName, protos.RecommendedAction_RESTART_BM), "remediated-event")
	require.NoError(t, err)

	assert.Equal(t, 1, attemptCount(ctx, t, r, nodeName))
	assert.NotEmpty(t, currentCR(ctx, t, r, nodeName), "the cap must not stop the event after a stop")
	assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.True(t, store.remediated["remediated-event"])
}

// TestStopRule_RecordedDecisionIsKept covers a pass that reads a decision stored by an earlier pass.
// A recorded stop holds without rule sets, and a recorded action holds against a stop rule set
// that matches now.
func TestStopRule_RecordedDecisionIsKept(t *testing.T) {
	t.Run("recorded stop without rule sets", func(t *testing.T) {
		ctx := t.Context()
		nodeName := "stop-rule-recorded-stop"
		eventID := nodeName + "-event"
		r, _, store := newStopReconciler(t, 0, false)
		prepareStopNode(ctx, t, r, nodeName, map[string]string{"test": "label"})

		event := withRecordedDecision(createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
			map[string]any{"ruleset": "removed-rule-set", "stopped": true})
		_, err := reconcileStopEvent(ctx, r, event, eventID)
		require.NoError(t, err)

		assert.Equal(t, string(statemanager.RemediationStoppedLabelValue), nodeStateLabel(ctx, t, nodeName))
		assert.Empty(t, currentCR(ctx, t, r, nodeName))
		assert.Empty(t, store.decisions, "the recorded stop is not written again")
		assert.Equal(t, map[string]bool{eventID: false}, store.remediated)
	})

	t.Run("recorded action with a matching stop rule set", func(t *testing.T) {
		ctx := t.Context()
		nodeName := "stop-rule-recorded-action"
		eventID := nodeName + "-event"
		r, _, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
		prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

		event := withRecordedDecision(createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
			map[string]any{"action": "RESTART_BM"})
		_, err := reconcileStopEvent(ctx, r, event, eventID)
		require.NoError(t, err)

		assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
		assert.NotEmpty(t, currentCR(ctx, t, r, nodeName))
		assert.Empty(t, store.decisions)
	})
}

// TestStopRule_StopsUnsupportedAction covers an action that has no entry in maintenance.actions.
// The rule sets decide before the action is read, so the stop applies and the node is not marked
// remediation-failed.
func TestStopRule_StopsUnsupportedAction(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-unsupported"
	eventID := nodeName + "-event"
	r, _, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT), eventID)
	require.NoError(t, err)

	assert.Equal(t, string(statemanager.RemediationStoppedLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Equal(t, datastore.RemediationDecision{RuleSet: "remediation-off", Stopped: true}, store.decisions[eventID])
	assert.InDelta(t, 0, testutil.ToFloat64(
		metrics.TotalUnsupportedRemediationActions.WithLabelValues("CONTACT_SUPPORT", nodeName)), 0)
}

// TestStopRule_StaleEventIsNotStopped covers an event that the live quarantine no longer holds. The
// rule sets are not evaluated, and the event is closed as it is without rule sets.
func TestStopRule_StaleEventIsNotStopped(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-stale"
	eventID := nodeName + "-event"
	r, _, store := newStopReconciler(t, 0, false, remediationOffRuleSet())

	createTestNode(ctx, nodeName, nil, remediationOffLabels)
	t.Cleanup(func() {
		require.NoError(t, testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{}))
	})
	applyQuarantineLabels(ctx, t, r, nodeName)

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.NoError(t, err)

	assert.Equal(t, string(statemanager.DrainSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.False(t, store.decisions[eventID].Stopped)
	assert.Empty(t, currentCR(ctx, t, r, nodeName))
	assert.Equal(t, map[string]bool{eventID: false}, store.remediated)
}

// TestStopRule_ResolvedEventIsNotStopped covers an event that the datastore already resolved while
// this pass held an older copy. The status is read again before the rule sets, so no stop is
// recorded and the label stays.
func TestStopRule_ResolvedEventIsNotStopped(t *testing.T) {
	ctx := t.Context()
	nodeName := "stop-rule-resolved"
	eventID := nodeName + "-event"
	r, watcher, store := newStopReconciler(t, 0, false, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

	remediated := true
	store.FindHealthEventsByQueryFn = func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus,
		error) {
		return []datastore.HealthEventWithStatus{{
			HealthEventStatus: datastore.HealthEventStatus{FaultRemediated: &remediated},
		}}, nil
	}

	_, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.NoError(t, err)

	assert.Equal(t, string(statemanager.DrainSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Empty(t, store.decisions, "a resolved event records no stop")
	assert.Empty(t, store.remediated)

	_, markProcessedCount, _, _ := watcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

// TestStopRule_LogCollectorRunsBeforeStop covers a stop with the log collector enabled. The stop is
// recorded on the first pass, and the label waits for the collector. A later pass restores the
// recorded stop even after the node no longer matches the rule set.
func TestStopRule_LogCollectorRunsBeforeStop(t *testing.T) {
	ctx := t.Context()
	namespace := "stop-rule-log-collector"
	useLogCollectorNamespace(ctx, t, namespace)

	nodeName := "stop-rule-log-collector"
	eventID := nodeName + "-event"
	r, _, store := newStopReconciler(t, 0, true, remediationOffRuleSet())
	prepareStopNode(ctx, t, r, nodeName, remediationOffLabels)

	result, err := reconcileStopEvent(ctx, r,
		createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM), eventID)
	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter, "the stop waits for the log collector")

	assert.Equal(t, datastore.RemediationDecision{RuleSet: "remediation-off", Stopped: true}, store.decisions[eventID])
	assert.Equal(t, string(statemanager.DrainSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
	assert.Empty(t, store.remediated)

	jobs, err := testClient.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	assert.Len(t, jobs.Items, 1)

	removeNodeLabel(ctx, t, nodeName, remediationOffLabelKey)

	event := withRecordedDecision(createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
		map[string]any{"ruleset": "remediation-off", "stopped": true})
	result, err = reconcileStopEvent(ctx, r, event, eventID)
	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter)

	assert.Empty(t, currentCR(ctx, t, r, nodeName), "a restored stop creates no CR")
	assert.Zero(t, attemptCount(ctx, t, r, nodeName))
}
