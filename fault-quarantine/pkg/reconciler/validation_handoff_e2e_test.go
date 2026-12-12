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

package reconciler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

func TestHandoffQuarantineFormats(t *testing.T) {
	const fault = `{"agent":"monitor","checkName":"gpu","nodeName":"node","id":"A"}`
	const sources = `[{"id":"A","tests":["basic"]}]`
	healthy := &protos.HealthEvent{Agent: "monitor", CheckName: "gpu", NodeName: "node", IsHealthy: true}
	for _, raw := range []string{fault, "[" + fault + "]"} {
		ok, err := resolvesCurrentQuarantine(raw, sources, healthy, false)
		require.NoError(t, err)
		require.True(t, ok)
	}
	ok, err := resolvesCurrentQuarantine("{", sources, healthy, false)
	require.Error(t, err)
	require.False(t, ok)
}

// TestValidationHandoff_RegistrationCompletesRecovery exercises a delayed LM registration without replaying the event.
func TestValidationHandoff_RegistrationCompletesRecovery(t *testing.T) {
	for _, scenario := range []string{"automatic_without_replay", "restart_before_registration", "transient_db_write",
		"retry_without_node_update", "source_expired_after_create"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			name := "handoff-identity-" + generateShortTestID()
			const check = "GpuNvlinkWatch"
			createE2ETestNode(ctx, t, name, nil, nil, nil, false)
			t.Cleanup(func() { _ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{}) })
			// Both nodes must be present at informer sync before sending their events.
			other := name + "-other"
			createE2ETestNode(ctx, t, other, nil, nil, nil, false)
			t.Cleanup(func() { _ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), other, metav1.DeleteOptions{}) })
			cfg := coldStartTestConfig()
			cfg.Validation = validationConfig([]config.ValidationRuleSet{{
				Enabled: true, Name: "validate", Version: "1", Tests: []string{"basic"},
				Match: config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "true"}}},
			}})
			cfg.Validation.PartialDrainEnabled = scenario == "source_expired_after_create"
			options := E2EReconcilerConfig{TomlConfig: cfg, HealthEventStore: mockHealthEventStoreWithDrainStatus(t, true)}
			sourceID := generateTestID()
			var expired atomic.Bool
			trigger := generateTestID()
			otherID := generateTestID()
			dbAuto := &coldStartDatabaseClient{statuses: map[string]string{}}
			options.HandoffDB = dbAuto
			dbAuto.failNextHandoffWrite = scenario == "transient_db_write"
			store := options.HealthEventStore.(*mockHealthEventStore)
			previous := store.findHealthEventsByQueryFn
			var failedReads atomic.Int32
			store.findHealthEventsByQueryFn = func(ctx context.Context, b datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
				_, args := b.ToSQL()
				if expired.Load() && len(args) == 1 && args[0] == sourceID {
					return nil, nil
				}
				if len(args) == 1 && args[0] == otherID {
					return []datastore.HealthEventWithStatus{{RawEvent: directStoredHealthEvent(otherID, other, check, false, true)}}, nil
				}
				if len(args) == 1 && args[0] == trigger {
					if scenario == "retry_without_node_update" && failedReads.Add(1) <= 3 {
						return nil, errors.New("temporary handoff lookup failure")
					}
					return []datastore.HealthEventWithStatus{{RawEvent: directStoredHealthEvent(args[0].(string), name, check, true, false)}}, nil
				}
				return previous(ctx, b)
			}
			firstCtx, stop := context.WithCancel(ctx)
			defer stop()
			firstOptions := options
			if scenario == "restart_before_registration" {
				firstOptions.HandoffDB = nil
			}
			_, w, _, _ := setupE2EReconcilerWithOptions(t, firstCtx, firstOptions)
			w.EventsChan <- &TestEvent{Data: createHealthEventBSON(sourceID, name, check, false, true, nil, model.StatusInProgress)}
			require.Eventually(t, func() bool {
				n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				return err == nil && n.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
			}, eventuallyTimeout, eventuallyPollInterval)
			msg := createHealthEventBSON(trigger, name, check, true, false, nil, model.StatusNotStarted)
			delete(msg["fullDocument"].(datastore.Event)["healtheventstatus"].(datastore.Event), "nodequarantined")
			w.EventsChan <- &TestEvent{Data: msg}
			require.Eventually(t, func() bool { return len(listValidationRequestTests(ctx, t, name)) == 1 }, eventuallyTimeout, eventuallyPollInterval)
			if scenario == "restart_before_registration" {
				stop()
				var restarted *Reconciler
				restarted, w, _, _ = setupE2EReconcilerWithOptions(t, ctx, options)
				replay := &coldStartHealthEventStore{findBatched: func(_ context.Context, _ datastore.QueryBuilder, _ int,
					visit func([]datastore.HealthEventWithStatus) error) error {
					return visit([]datastore.HealthEventWithStatus{{RawEvent: msg["fullDocument"].(datastore.Event)}})
				}}
				completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
					HealthEventStore: replay, EventProcessor: newColdStartEventProcessor(t, restarted, dbAuto),
				})
				require.NoError(t, err)
				require.True(t, completed)
				require.Empty(t, dbAuto.status(trigger))
				require.Empty(t, dbAuto.completion(trigger))
			}
			w.EventsChan <- &TestEvent{Data: createHealthEventBSON(otherID, other, check, false, true, nil, model.StatusInProgress)}
			require.Eventually(t, func() bool {
				n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, other, metav1.GetOptions{})
				return err == nil && n.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
			}, eventuallyTimeout, eventuallyPollInterval)
			n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Empty(t, n.Annotations[annotationutil.ValidationSessionKey])
			require.NotEmpty(t, n.Annotations[common.QuarantineHealthEventAnnotationKey])
			require.True(t, n.Spec.Unschedulable)
			require.NotEmpty(t, n.Spec.Taints)
			expired.Store(scenario == "source_expired_after_create")
			registerLMHoldForTest(ctx, t, name)
			n, err = e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			entries, err := annotationutil.ParseValidationSession(n.Annotations[annotationutil.ValidationSessionKey])
			require.NoError(t, err)
			require.Len(t, entries, 1)
			t.Cleanup(func() {
				_ = e2eTestDynamicClient.Resource(validationRequestGVR).Delete(context.Background(), entries[0].Name, metav1.DeleteOptions{})
			})
			t.Logf("other node quarantined before LM registration; registered %s; observing without replay", entries[0].Name)
			require.EventuallyWithT(t, func(assert *assert.CollectT) {
				current, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				require.NoError(assert, err)
				require.True(assert, current.Spec.Unschedulable)
				require.Equal(assert, n.Spec.Taints, current.Spec.Taints)
				require.Empty(assert, current.Annotations[common.QuarantineHealthEventAnnotationKey], "FQ annotation remains after registration")
			}, eventuallyTimeout, eventuallyPollInterval)
			require.Equal(t, string(model.UnQuarantined), dbAuto.status(trigger))
			require.Empty(t, dbAuto.status(otherID))
			if scenario == "retry_without_node_update" {
				require.GreaterOrEqual(t, failedReads.Load(), int32(4))
			}
		})
	}
}

// registerLMHoldForTest models LM's write against envtest. The FQ suite does not run the LM controller.
func registerLMHoldForTest(ctx context.Context, t *testing.T, nodeName string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(listValidationRequestTests(ctx, t, nodeName)) == 1
	}, eventuallyTimeout, eventuallyPollInterval)
	list, err := e2eTestDynamicClient.Resource(validationRequestGVR).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	for _, request := range list.Items {
		for _, owner := range request.GetOwnerReferences() {
			if owner.Kind != "Node" || owner.Name != nodeName {
				continue
			}
			tests, _, err := unstructured.NestedStringSlice(request.Object, "spec", "tests")
			require.NoError(t, err)
			require.NoError(t, kubeclient.RetryNodePatch(func() error {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				if err != nil {
					return err
				}
				value, err := annotationutil.EnsureValidationSessionEntry(
					node.Annotations[annotationutil.ValidationSessionKey],
					annotationutil.ValidationSessionEntry{Name: request.GetName(), Tests: tests})
				if err != nil {
					return err
				}
				node.Annotations[annotationutil.ValidationSessionKey] = value
				_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
				return err
			}))
			return
		}
	}
	t.Fatal("validation request not found")
}

// resumeMockValidationHandoff explicitly replays recovery in older tests whose watcher is a callback-only mock.
func resumeMockValidationHandoff(ctx context.Context, t *testing.T, r *Reconciler, nodeName, check string) {
	t.Helper()
	registerLMHoldForTest(ctx, t, nodeName)
	db := &coldStartDatabaseClient{statuses: map[string]string{}}
	processor := newColdStartEventProcessor(t, r, db)
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	require.NoError(t, err)
	require.Len(t, entries, 1)
	request, err := e2eTestDynamicClient.Resource(validationRequestGVR).Get(ctx, entries[0].Name, metav1.GetOptions{})
	require.NoError(t, err)
	id := request.GetAnnotations()[common.ValidationRecoveryEventID]
	require.NotEmpty(t, id)
	event, err := eventutil.ParseHealthEventFromEvent(directStoredHealthEvent(id, nodeName, check, true, false))
	require.NoError(t, err)
	_, err = processor.ProcessStoredEvent(ctx, event, id)
	require.NoError(t, err)
}
